#!/usr/bin/env python3
"""
A pretend Orb API that runs on your own computer, so you can rehearse
ingest_orb_events.py end to end WITHOUT a real API key and without touching Orb.

HOW TO USE (two terminal windows)

  Window 1 - start the fake Orb:
      python mock_orb_server.py

  Window 2 - run the real script against it (any key text works):
      export ORB_API_KEY=fake-key
      python ingest_orb_events.py ~/Downloads/sample_data.csv --mode direct \
             --base-url http://127.0.0.1:8080/v1 --out-dir orb_ingest_output/mock_direct
      python ingest_orb_events.py ~/Downloads/sample_data.csv --verify \
             --base-url http://127.0.0.1:8080/v1 --out-dir orb_ingest_output/mock_backfill
  (orb_ingest_output/ is already in .gitignore, so these test results are never committed.)

  Stop the fake Orb with Ctrl+C: it prints the usage totals it holds, which is
  what a real Orb usage view should show. They should match the script's
  "Control totals" table.

  Handy extras:
      ORB_API_KEY=bad-key        -> the fake Orb answers 401 (tests the wrong-key path)
      python mock_orb_server.py --flaky 0.2   -> 20% of ingest calls fail with 503
                                                 (tests SDK retries)

IMPORTANT - THIS IS A SIMULATION, NOT THE REAL ORB.
It follows what Orb's docs say (grace period, 5-minute future rule, required
fields, idempotency, backfill create -> ingest -> close). Everything else is my
assumption (marked ASSUMPTION below). Passing here does not prove the real Orb
will accept your data. Only the sandbox can.
"""
import argparse
import json
import random
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

LOCK = threading.Lock()
STATE = {"direct": {}, "backfills": {}, "counter": 0}
ALLOWED_EVENT_FIELDS = {"customer_id", "external_customer_id", "event_name",
                        "timestamp", "properties", "idempotency_key"}
REQUIRED_EVENT_FIELDS = ("event_name", "timestamp", "properties", "idempotency_key")


def parse_ts(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def validate_event(event, now, grace, backfill):
    """Returns a list of problems (empty list = valid). Mirrors Orb's documented rules."""
    problems = []
    for name in REQUIRED_EVENT_FIELDS:
        if name not in event:
            problems.append(f"missing required field '{name}'")
    for name in event:
        if name not in ALLOWED_EVENT_FIELDS:
            problems.append(f"unexpected field '{name}'")
    ids = [bool(event.get("customer_id")), bool(event.get("external_customer_id"))]
    if sum(ids) != 1:
        problems.append("exactly one of customer_id and external_customer_id is required")
    props = event.get("properties")
    if isinstance(props, dict):
        for key, value in props.items():
            if not isinstance(value, (str, int, float, bool)):
                problems.append(f"property '{key}' must be a string, number or boolean")
    elif "properties" in event:
        problems.append("properties must be an object")
    try:
        ts = parse_ts(event.get("timestamp", ""))
    except (ValueError, TypeError):
        problems.append("timestamp must be ISO 8601 in UTC, like 2026-02-15T00:00:00Z")
        return problems
    if backfill is None:
        if ts < now - grace:
            problems.append(f"timestamp is older than the grace period ({grace.total_seconds() / 3600:g} hours)")
        if ts > now + timedelta(minutes=5):
            problems.append("timestamp is more than 5 minutes in the future")
    else:
        if not (backfill["start"] <= ts < backfill["end"]):
            problems.append("timestamp is outside the backfill timeframe")  # ASSUMPTION
    return problems


def visible_events():
    """Direct events, plus events of backfills that have been CLOSED."""
    events = dict(STATE["direct"])
    for bf in STATE["backfills"].values():
        if bf["status"] == "reflected":
            events.update(bf["events"])  # ASSUMPTION: only visible after close
    return events


def usage_table():
    totals = {}
    for event in visible_events().values():
        props = event.get("properties", {})
        key = (event.get("external_customer_id") or event.get("customer_id"), props.get("speed", "?"))
        totals[key] = totals.get(key, 0) + int(props.get("transaction_count", 0))
    return totals


def print_usage(title):
    totals = usage_table()
    print(f"\n--- {title} ---")
    if not totals:
        print("  (no usage visible)")
    else:
        accounts = sorted({a for a, _ in totals})
        print(f"  {'account':<22}{'standard':>12}{'sameday':>12}")
        for account in accounts:
            print(f"  {account:<22}{totals.get((account, 'standard'), 0):>12,}"
                  f"{totals.get((account, 'sameday'), 0):>12,}")
    print()


def make_handler(grace, flaky):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send_json(self, code, body, note=""):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            print(f"{self.command:<5} {self.path.split('?')[0]:<42} -> {code} {note}", flush=True)

        def error(self, code, kind, title, **extra):
            self.send_json(code, {"type": f"https://docs.withorb.com/reference/error-responses#{kind}",
                                  "status": code, "title": title, **extra}, f"({title})")

        def read_body(self):
            length = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(length) or b"{}")

        def authorized(self):
            token = (self.headers.get("Authorization") or "").replace("Bearer", "").strip()
            if not token or token == "bad-key":
                self.error(401, "401-authentication-error", "Invalid API key")
                return False
            return True

        def route(self):
            path = urlparse(self.path).path.rstrip("/")
            return path[3:] if path.startswith("/v1") else path

        def do_GET(self):
            path = self.route()
            if path == "/_mock/usage":
                return self.send_json(200, {f"{a}|{s}": n for (a, s), n in usage_table().items()})
            if not self.authorized():
                return
            if path.startswith("/events/backfills/"):
                bf = STATE["backfills"].get(path.rsplit("/", 1)[-1])
                if not bf:
                    return self.error(404, "404-resource-not-found", "Backfill not found")
                return self.send_json(200, self.backfill_json(bf))
            self.error(404, "404-url-not-found", "URL not found")

        @staticmethod
        def backfill_json(bf):
            return {"id": bf["id"], "status": bf["status"], "events_ingested": len(bf["events"]),
                    "timeframe_start": bf["start"].isoformat(), "timeframe_end": bf["end"].isoformat(),
                    "replace_existing_events": bf["replace"]}

        def do_POST(self):
            path = self.route()
            if not self.authorized():
                return
            body = self.read_body()
            with LOCK:
                if path == "/ingest":
                    return self.ingest(body)
                if path == "/events/backfills":
                    return self.create_backfill(body)
                if path.startswith("/events/backfills/") and path.endswith(("/close", "/revert")):
                    return self.close_or_revert(path)
                if path == "/events/search":
                    return self.search(body)
            self.error(404, "404-url-not-found", "URL not found")

        def create_backfill(self, body):
            try:
                start, end = parse_ts(body["timeframe_start"]), parse_ts(body["timeframe_end"])
            except (KeyError, ValueError):
                return self.error(400, "400-request-validation-errors", "Bad timeframe", validation_errors=["timeframe"])
            if start >= end:
                return self.error(400, "400-constraint-violation", "timeframe_start must be before timeframe_end")
            STATE["counter"] += 1
            bf = {"id": f"bf_mock_{STATE['counter']}", "status": "pending", "start": start, "end": end,
                  "replace": bool(body.get("replace_existing_events")), "events": {}}
            STATE["backfills"][bf["id"]] = bf
            self.send_json(200, self.backfill_json(bf), f"(created {bf['id']})")

        def close_or_revert(self, path):
            parts = path.split("/")
            bf = STATE["backfills"].get(parts[-2])
            if not bf:
                return self.error(404, "404-resource-not-found", "Backfill not found")
            if bf["status"] != "pending":
                return self.error(400, "400-constraint-violation", f"Backfill is already {bf['status']}")
            bf["status"] = "reflected" if parts[-1] == "close" else "reverted"
            self.send_json(200, self.backfill_json(bf), f"({bf['id']} {bf['status']}, {len(bf['events'])} events)")
            if bf["status"] == "reflected":
                print_usage("usage this fake Orb would now show")

        def ingest(self, body):
            if flaky and random.random() < flaky:
                return self.error(503, "500-internal-server-error", "Temporary failure (simulated)")
            backfill = None
            backfill_id = parse_qs(urlparse(self.path).query).get("backfill_id", [None])[0]
            if backfill_id:
                backfill = STATE["backfills"].get(backfill_id)
                if not backfill:
                    return self.error(404, "404-resource-not-found", "Backfill not found")
                if backfill["status"] != "pending":
                    return self.error(400, "400-constraint-violation", f"Backfill is {backfill['status']}, not open")
            events = body.get("events", [])
            now = datetime.now(timezone.utc)
            failures, first_by_key = [], {}
            for event in events:
                problems = validate_event(event, now, grace, backfill)
                key = event.get("idempotency_key")
                if key in first_by_key and first_by_key[key] != event:
                    problems.append("duplicate idempotency_key with a different body")
                first_by_key.setdefault(key, event)
                if problems:
                    failures.append({"idempotency_key": key, "validation_errors": problems})
            if failures:
                # Simulation: any invalid event rejects the whole request, like a 4xx "payload error".
                return self.send_json(400, {"type": "https://docs.withorb.com/reference/error-responses#400-request-validation-errors",
                                            "status": 400, "title": "Event validation failed",
                                            "validation_failed": failures},
                                      f"({len(failures)}/{len(events)} invalid: {failures[0]['validation_errors'][0]})")
            target = backfill["events"] if backfill else STATE["direct"]
            for event in events:
                target.setdefault(event["idempotency_key"], event)  # idempotent: first one wins
            where = f"backfill {backfill['id']}" if backfill else "direct"
            self.send_json(200, {"validation_failed": []}, f"({len(events)} events accepted, {where})")

        def search(self, body):
            events = visible_events()
            found = [{"id": k, **events[k]} for k in body.get("event_ids", []) if k in events]
            self.send_json(200, {"data": found}, f"({len(found)} of {len(body.get('event_ids', []))} found)")

    return Handler


def main():
    parser = argparse.ArgumentParser(description="Pretend Orb API for rehearsing the ingestion script.")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--grace-hours", type=float, default=12, help="Orb's default grace period is 12 hours")
    parser.add_argument("--flaky", type=float, default=0.0, help="chance (0-1) that an ingest call fails with 503")
    args = parser.parse_args()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(timedelta(hours=args.grace_hours), args.flaky))
    print(f"Fake Orb listening on http://127.0.0.1:{args.port}/v1  (grace period {args.grace_hours}h, flaky={args.flaky})")
    print("Use --base-url http://127.0.0.1:%d/v1 and any ORB_API_KEY. Ctrl+C to stop.\n" % args.port, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print_usage("final usage this fake Orb holds")


if __name__ == "__main__":
    main()
