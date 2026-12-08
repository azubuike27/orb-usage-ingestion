"""
Tests for ingest_orb_events.py.

The integration tests talk to a small LOCAL MOCK of Orb's API. They prove our own
logic (cleaning, batching, bisecting bad events, resume, close-only-on-success).
They do NOT prove how the real Orb API behaves - that has to be checked in the sandbox.

Run:  python -m unittest -v test_ingest.py
"""
import csv
import io
import json
import os
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, urlparse

import ingest_orb_events as ing

HEADER = "account_id,month,transaction_id,account_type,bank_id,standard,sameday\n"

TRICKY_CSV = HEADER + "\n".join([
    'acme,02-2026,aaa111,checking,bank_a,"1,290",3',   # thousands separator -> 2 events
    "acme,02-2026,bbb222,savings,bank_b,5",            # short row: sameday missing -> 1 event
    "beta,02-2026,8.90E+08,checking,bank_a,,7",        # corrupted id + blank standard -> 1 event
    "beta,02-2026,ddd444,checking,bank_a,0,0",         # zeros -> no events, not an error
    "gamma,02-2026,eee555,checking,bank_a,abc,1",      # not a number -> rejected
    "gamma,02-2026,fff666,checking,bank_a,1,5,9",      # extra field -> rejected
    "gamma,13-2026,ggg777,checking,bank_a,1,1",        # bad month -> rejected
]) + "\n"

CLEAN_CSV = HEADER + "\n".join([
    'acme,02-2026,aaa111,checking,bank_a,"1,290",3',
    "acme,02-2026,bbb222,savings,bank_b,5",
    "beta,02-2026,ccc333,checking,bank_a,,7",
    "beta,02-2026,ddd444,checking,bank_a,0,0",
]) + "\n"


# --------------------------------------------------------------------------- #
# Unit tests
# --------------------------------------------------------------------------- #
class ParseCountTests(unittest.TestCase):
    def test_accepts(self):
        for raw, want in [("1,290", 1290), ("23,980", 23980), ("0", 0), ("12.0", 12),
                          ("", None), (None, None), ("  7 ", 7)]:
            self.assertEqual(ing.parse_count(raw, "standard"), want, raw)

    def test_rejects(self):
        for raw in ["1,5", "-3", "1.5", "1e3", "abc", "1,29", "12,34,567"]:
            with self.assertRaises(ing.RowRejected, msg=raw):
                ing.parse_count(raw, "standard")


class TimeTests(unittest.TestCase):
    def test_midpoints(self):
        self.assertEqual(ing.event_timestamp(2026, 2), "2026-02-15T00:00:00Z")   # 28 days
        self.assertEqual(ing.event_timestamp(2026, 1), "2026-01-16T12:00:00Z")   # 31 days

    def test_december_rolls_over(self):
        start, end = ing.month_bounds(2025, 12)
        self.assertEqual(ing.iso(end), "2026-01-01T00:00:00Z")


class CleanRowTests(unittest.TestCase):
    def clean(self, **overrides):
        row = dict(account_id="acme", month="02-2026", transaction_id="abc123",
                   account_type="checking", bank_id="bank_a", standard="10", sameday="2")
        row.update(overrides)
        return ing.clean_row(row, "payment_transactions", False, ing.Stats(), 2)

    def test_two_events_per_full_row(self):
        events = self.clean()
        self.assertEqual([e["properties"]["speed"] for e in events], ["standard", "sameday"])
        self.assertEqual([e["properties"]["transaction_count"] for e in events], [10, 2])
        self.assertTrue(all(isinstance(e["properties"]["transaction_count"], int) for e in events))
        self.assertEqual(events[0]["idempotency_key"], "2026-02:abc123:standard")

    def test_derived_key_is_stable(self):
        a = self.clean(transaction_id="8.90E+08")
        b = self.clean(transaction_id="8.90E+08")
        self.assertEqual(a[0]["idempotency_key"], b[0]["idempotency_key"])
        self.assertIn("derived-", a[0]["idempotency_key"])
        self.assertTrue(a[0]["properties"]["id_derived"])

    def test_real_hex_id_that_looks_numeric_is_kept(self):
        events = self.clean(transaction_id="12e45678")  # hex, NOT scientific notation
        self.assertEqual(events[0]["idempotency_key"], "2026-02:12e45678:standard")

    def test_blank_is_not_zero(self):
        events = self.clean(standard="", sameday="4")
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["properties"]["speed"], "sameday")

    def test_all_blank_rejected(self):
        with self.assertRaises(ing.RowRejected):
            self.clean(standard="", sameday="")

    def test_bad_cell_rejects_whole_row(self):
        with self.assertRaises(ing.RowRejected):
            self.clean(standard="10", sameday="oops")


# --------------------------------------------------------------------------- #
# Mock Orb server
# --------------------------------------------------------------------------- #
def make_server(poison=(), fail_first_ingest=False, status_override=None,
                pending_fetches=0, never_reflect=False):
    """
    poison: transaction_count values that make the mock reject a whole batch with 400.
    pending_fetches / never_reflect: like real Orb, a CLOSED backfill reports 'pending'
    for a while before 'reflected' (or never, to test giving up).
    """
    st = {"poison": set(poison), "ingest_calls": 0, "created": 0, "closed": [],
          "ingest_backfill_ids": [], "keys": set(), "fail_first": fail_first_ingest,
          "fetch_calls": 0, "pending_fetches": pending_fetches, "never_reflect": never_reflect}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, body):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(n) or b"{}")

        def do_GET(self):
            path = urlparse(self.path).path.rstrip("/")
            if "/events/backfills/" in path:
                bf_id = path.rsplit("/", 1)[-1]
                st["fetch_calls"] += 1
                reflected = (bf_id in st["closed"] and not st["never_reflect"]
                             and st["fetch_calls"] > st["pending_fetches"])
                return self._send(200, {"id": bf_id, "status": "reflected" if reflected else "pending",
                                        "events_ingested": len(st["keys"]) if reflected else 0})
            self._send(404, {"status": 404, "title": "not found"})

        def do_POST(self):
            parsed = urlparse(self.path)
            path, body = parsed.path.rstrip("/"), self._body()
            if status_override:
                return self._send(status_override, {"status": status_override, "title": "forced"})
            if path.endswith("/ingest"):
                st["ingest_calls"] += 1
                st["ingest_backfill_ids"].append(parse_qs(parsed.query).get("backfill_id", [None])[0])
                if st["fail_first"] and st["ingest_calls"] == 1:
                    return self._send(503, {"status": 503, "title": "try again"})
                events = body["events"]
                if any(e["properties"]["transaction_count"] in st["poison"] for e in events):
                    return self._send(400, {"type": "x#400-request-validation-errors", "status": 400,
                                            "title": "validation", "validation_errors": ["bad event"]})
                st["keys"].update(e["idempotency_key"] for e in events)
                return self._send(200, {"validation_failed": []})
            if path.endswith("/events/backfills"):
                st["created"] += 1
                return self._send(200, {"id": f"bf_test_{st['created']}", "status": "pending"})
            if "/events/backfills/" in path and path.endswith("/close"):
                st["closed"].append(path.split("/")[-2])
                return self._send(200, {"id": path.split("/")[-2], "status": "reflected"})
            if path.endswith("/events/search"):
                found = [{"id": k} for k in body.get("event_ids", []) if k in st["keys"]]
                return self._send(200, {"data": found})
            self._send(404, {"status": 404, "title": "not found"})

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, st


class IntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        env = mock.patch.dict(os.environ, {"ORB_API_KEY": "test-key"})
        env.start()
        self.addCleanup(env.stop)
        self.addCleanup(self.tmp.cleanup)

    def serve(self, **kw):
        server, st = make_server(**kw)
        self.addCleanup(server.server_close)   # cleanups run last-in-first-out,
        self.addCleanup(server.shutdown)       # so shutdown happens before close
        self.base = f"http://127.0.0.1:{server.server_port}/v1"
        return st

    def write_csv(self, text):
        path = self.dir / "data.csv"
        path.write_text(text)
        return str(path)

    def run_script(self, csv_path, *extra):
        out = str(self.dir / "out")
        return ing.main([csv_path, "--out-dir", out, "--base-url", self.base, *extra])

    def summary(self):
        return json.loads((self.dir / "out" / "summary.json").read_text())

    def failed_events(self):
        text = (self.dir / "out" / "failed_events.jsonl").read_text().strip()
        return [json.loads(line) for line in text.splitlines()] if text else []

    # ---- cleaning, end to end ----
    def test_tricky_rows_are_handled_and_exit_code_is_2(self):
        st = self.serve()
        code = self.run_script(self.write_csv(TRICKY_CSV))
        c = self.summary()["counts"]
        self.assertEqual(code, 2)                      # sent fine, but rows were rejected
        self.assertEqual(c["events_queued"], 4)
        self.assertEqual(c["events_ingested"], 4)
        self.assertEqual(c["rows_rejected"], 3)
        self.assertEqual(c["derived_ids"], 1)
        self.assertEqual(c["rows_without_usage"], 1)
        rejected = list(csv.reader(io.StringIO((self.dir / "out" / "rejected_rows.csv").read_text())))
        self.assertEqual(len(rejected) - 1, 3)
        self.assertEqual(st["closed"], ["bf_test_1"])

    def test_dry_run_sends_nothing_and_needs_no_key(self):
        st = self.serve()
        with mock.patch.dict(os.environ, {}, clear=True):
            code = self.run_script(self.write_csv(CLEAN_CSV), "--dry-run")
        self.assertEqual(code, 0)
        self.assertEqual(st["ingest_calls"], 0)
        self.assertEqual(st["created"], 0)
        self.assertTrue((self.dir / "out" / "events_preview.jsonl").exists())

    # ---- backfill lifecycle ----
    def test_backfill_flow_and_rerun_guard(self):
        st = self.serve()
        path = self.write_csv(CLEAN_CSV)
        self.assertEqual(self.run_script(path), 0)
        self.assertEqual(st["created"], 1)
        self.assertTrue(all(b == "bf_test_1" for b in st["ingest_backfill_ids"]))
        self.assertEqual(st["closed"], ["bf_test_1"])

        self.assertEqual(self.run_script(path), 1)     # refused: already backfilled and closed
        self.assertEqual(st["created"], 1)

        self.assertEqual(self.run_script(path, "--force"), 0)
        self.assertEqual(st["created"], 2)

    def test_direct_mode_has_no_backfill(self):
        st = self.serve()
        self.assertEqual(self.run_script(self.write_csv(CLEAN_CSV), "--mode", "direct"), 0)
        self.assertEqual(st["created"], 0)
        self.assertEqual(st["ingest_backfill_ids"], [None])

    def test_backfill_refused_after_direct_run_that_ingested(self):
        st = self.serve()                                   # mock accepts direct events here
        path = self.write_csv(CLEAN_CSV)
        self.assertEqual(self.run_script(path, "--mode", "direct"), 0)
        self.assertEqual(self.run_script(path), 1)          # backfill refused: would double count
        self.assertEqual(st["created"], 0)
        self.assertEqual(self.run_script(path, "--replace-existing"), 0)   # replacing is safe
        self.assertEqual(st["created"], 1)

    def test_backfill_allowed_after_direct_run_that_ingested_nothing(self):
        st = self.serve(poison={1290, 3, 5, 7})             # every direct batch is rejected
        path = self.write_csv(CLEAN_CSV)
        self.assertEqual(self.run_script(path, "--mode", "direct"), 1)
        self.assertEqual(self.summary()["counts"].get("events_ingested", 0), 0)
        st["poison"].clear()
        self.assertEqual(self.run_script(path), 0)          # nothing to double count
        self.assertEqual(st["created"], 1)

    # ---- failures ----
    def test_bad_event_is_isolated_backfill_stays_open_then_resumes(self):
        rows = [f"acct{i},02-2026,id{i:03d},checking,bank_a,{i + 1},1" for i in range(1, 31)]
        rows[6] = "acct7,02-2026,id007,checking,bank_a,1029,1"   # the poison row
        path = self.write_csv(HEADER + "\n".join(rows) + "\n")
        st = self.serve(poison={1029})

        self.assertEqual(self.run_script(path, "--batch-size", "10"), 1)
        c = self.summary()["counts"]
        failed = self.failed_events()
        self.assertEqual(c["events_failed"], 1)
        self.assertEqual(c["events_ingested"], 59)               # 60 events minus the 1 poison
        self.assertEqual(failed[0]["event"]["properties"]["transaction_count"], 1029)
        self.assertEqual(st["closed"], [])                       # NOT closed with partial data

        st["poison"].clear()                                     # "fix the cause", re-run
        self.assertEqual(self.run_script(path, "--batch-size", "10"), 0)
        self.assertEqual(st["created"], 1)                       # resumed, did not create a new one
        self.assertEqual(st["closed"], ["bf_test_1"])
        self.assertEqual(len(st["keys"]), 60)                    # every event is now in

    def test_systemic_rejection_stops_early(self):
        rows = [f"acct{i},02-2026,id{i:03d},checking,bank_a,{i + 1},{i + 1}" for i in range(1, 61)]
        st = self.serve(poison=set(range(1, 200)))               # mock rejects everything
        self.assertEqual(self.run_script(self.write_csv(HEADER + "\n".join(rows) + "\n"),
                                         "--batch-size", "60"), 1)
        self.assertTrue(self.summary()["aborted"])
        self.assertLess(st["ingest_calls"], 40)                  # did not grind through ~240 calls
        self.assertEqual(st["closed"], [])

    def test_transient_error_is_retried_by_sdk(self):
        st = self.serve(fail_first_ingest=True)
        self.assertEqual(self.run_script(self.write_csv(CLEAN_CSV)), 0)
        self.assertGreaterEqual(st["ingest_calls"], 2)

    def test_bad_api_key_stops_immediately(self):
        st = self.serve(status_override=401)
        self.assertEqual(self.run_script(self.write_csv(CLEAN_CSV)), 1)
        self.assertEqual(st["ingest_calls"], 0)

    def test_verify_finds_events(self):
        self.serve()
        self.assertEqual(self.run_script(self.write_csv(CLEAN_CSV), "--verify"), 0)

    def test_verify_waits_until_backfill_is_reflected(self):
        self.serve(pending_fetches=2)
        with mock.patch.object(ing, "VERIFY_POLL_SECONDS", 0.05), \
             self.assertLogs("orb_ingest", level="INFO") as logs:
            self.assertEqual(self.run_script(self.write_csv(CLEAN_CSV), "--verify"), 0)
        text = "\n".join(logs.output)
        self.assertIn("waiting for 'reflected'", text)
        self.assertIn("status=reflected", text)
        self.assertIn("4 of 4 sampled events found", text)

    def test_verify_gives_up_politely_if_never_reflected(self):
        self.serve(never_reflect=True)
        with mock.patch.object(ing, "VERIFY_POLL_SECONDS", 0.05), \
             mock.patch.object(ing, "VERIFY_WAIT_SECONDS", 0.2), \
             self.assertLogs("orb_ingest", level="INFO") as logs:
            self.assertEqual(self.run_script(self.write_csv(CLEAN_CSV), "--verify"), 0)
        text = "\n".join(logs.output)
        self.assertIn("still 'pending'", text)
        self.assertNotIn("sampled events found", text)   # no misleading "not found"

    def test_missing_column_is_fatal(self):
        self.serve()
        bad = "account_id,month\nacme,02-2026\n"
        self.assertEqual(self.run_script(self.write_csv(bad)), 1)

    def test_bom_in_header_is_tolerated(self):
        self.serve()
        path = self.dir / "bom.csv"
        path.write_bytes(b"\xef\xbb\xbf" + CLEAN_CSV.encode())
        self.assertEqual(self.run_script(str(path), "--dry-run"), 0)


if __name__ == "__main__":
    unittest.main()
