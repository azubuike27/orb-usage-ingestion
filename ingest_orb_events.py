#!/usr/bin/env python3
"""
Ingest the sample payments CSV into Orb as usage events.

WHAT ONE EVENT MEANS
    Each CSV row is a MONTHLY TOTAL for one (account, bank, account type), split
    into two columns: `standard` and `sameday` payment counts. Each row becomes up
    to two events, one per speed:

        event_name            payment_transactions   (configurable)
        external_customer_id  account_id
        timestamp             midpoint of the month, UTC
        idempotency_key       <YYYY-MM>:<transaction_id>:<speed>
        properties            transaction_count (int), speed, account_type,
                              bank_id, billing_month, source_transaction_id

    One event carries MANY transactions, so the Orb metric must SUM
    `transaction_count`. A COUNT metric would count events, not transactions.

WHY BACKFILL IS THE DEFAULT MODE
    Orb rejects events whose timestamp is older than the account's grace period
    (12 hours by default). February data sent in November is far outside that, so
    it goes through Orb's backfill flow: create backfill -> ingest events with
    backfill_id -> close backfill. `--mode direct` skips backfill; use it to see
    the real rejection message for yourself. If a direct run does get events in,
    a later backfill of the same file is refused (it would count them twice)
    unless you pass --replace-existing or --force.

EXIT CODES
    0  everything sent, nothing rejected
    1  API failures, or the run was aborted (details in failed_events.jsonl)
    2  everything valid was sent, but some CSV rows were rejected or skipped
       (details in rejected_rows.csv). Never treat 2 as "all good" for billing.

Standard library plus the official Orb SDK (`pip install orb-billing`).
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from itertools import islice
from pathlib import Path

import orb

log = logging.getLogger("orb_ingest")

EXTRA = "__extra__"  # DictReader stores surplus fields under this key
REQUIRED_COLUMNS = [
    "account_id", "month", "transaction_id",
    "account_type", "bank_id", "standard", "sameday",
]
SPEEDS = ("standard", "sameday")
KNOWN_ACCOUNT_TYPES = {"checking", "savings"}

MONTH_RE = re.compile(r"^(0[1-9]|1[0-2])-(\d{4})$")             # MM-YYYY
THOUSANDS_RE = re.compile(r"^\d{1,3}(,\d{3})+$")                 # 1,290 / 23,980
PLAIN_NUMBER_RE = re.compile(r"^\d+(\.\d+)?$")                   # 12 / 12.0
SCI_NOTATION_ID_RE = re.compile(r"^\d+\.\d+[eE][+-]?\d+$")       # 8.90E+08

SYSTEMIC_FAILURE_THRESHOLD = 10        # this many single-event rejections in a row -> stop
MAX_CONSECUTIVE_TRANSIENT_BATCHES = 3  # this many dead batches in a row -> stop
VERIFY_SAMPLE_SIZE = 100
VERIFY_POLL_SECONDS = 10   # how often --verify asks Orb whether a closed backfill is reflected
VERIFY_WAIT_SECONDS = 300  # how long --verify waits for that before giving up


class RowRejected(Exception):
    """This CSV row cannot be turned into events."""


class FatalError(Exception):
    """Stop the whole run (bad key, systemic rejection, API down)."""


@dataclass
class Stats:
    counts: Counter = field(default_factory=Counter)
    queued: Counter = field(default_factory=Counter)    # (account, speed) -> transactions
    ingested: Counter = field(default_factory=Counter)  # same, only what Orb accepted
    sample_keys: list = field(default_factory=list)     # for --verify
    first_error: str = ""
    consecutive_rejections: int = 0
    consecutive_transient: int = 0


# --------------------------------------------------------------------------- #
# Time helpers
# --------------------------------------------------------------------------- #
def iso(dt: datetime) -> str:
    """Orb wants ISO 8601 in UTC with no offset, e.g. 2026-02-15T00:00:00Z."""
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def month_bounds(year: int, month: int):
    """[start, end) of a calendar month in UTC."""
    start = datetime(year, month, 1, tzinfo=timezone.utc)
    end = datetime(year + (month == 12), month % 12 + 1, 1, tzinfo=timezone.utc)
    return start, end


def event_timestamp(year: int, month: int) -> str:
    """
    The CSV has no timestamp, only a month. Orb's docs recommend the MIDPOINT of
    the interval for usage reported in aggregate. Midpoint (not the 1st, not the
    last second) keeps the event safely inside the month even if a customer's
    timezone shifts the billing-period boundary by several hours.
    """
    start, end = month_bounds(year, month)
    return iso(start + (end - start) / 2)


# --------------------------------------------------------------------------- #
# Cleaning
# --------------------------------------------------------------------------- #
def parse_month(raw: str):
    match = MONTH_RE.match(raw)
    if not match:
        raise RowRejected(f"month {raw!r} is not MM-YYYY")
    return int(match.group(2)), int(match.group(1))


def parse_count(raw, column: str):
    """
    Returns an int, or None when the cell is blank/missing.
    Blank is NOT zero: blank means "we don't know", zero means "none happened".
    """
    if raw is None or raw.strip() == "":
        return None
    text = raw.strip()
    if "," in text:
        # Only accept commas as thousands separators ("1,290"). A European
        # decimal comma ("1,5") would silently become 15 if we just stripped it.
        if not THOUSANDS_RE.match(text):
            raise RowRejected(f"{column}={raw!r} has a comma that is not a thousands separator")
        text = text.replace(",", "")
    if not PLAIN_NUMBER_RE.match(text):
        raise RowRejected(f"{column}={raw!r} is not a plain non-negative number")
    value = Decimal(text)
    if value != value.to_integral_value():
        raise RowRejected(f"{column}={raw!r} is not a whole number")
    return int(value)


def clean_row(row: dict, event_name: str, keep_zeros: bool, stats: Stats, line: int):
    """One CSV row -> list of Orb events. Raises RowRejected if the row is unusable."""
    if row.get(EXTRA):
        raise RowRejected(f"{len(row[EXTRA])} unexpected extra field(s)")

    text = {c: (row.get(c) or "").strip() for c in REQUIRED_COLUMNS}
    for column in ("account_id", "month", "account_type", "bank_id"):
        if not text[column]:
            raise RowRejected(f"{column} is empty")

    year, month = parse_month(text["month"])
    # Parse BOTH counts before building anything, so a bad cell rejects the whole
    # row instead of half-billing it.
    counts = {s: parse_count(row.get(s), s) for s in SPEEDS}
    if all(v is None for v in counts.values()):
        raise RowRejected("no usage values at all")

    if text["account_type"] not in KNOWN_ACCOUNT_TYPES:
        stats.counts["unknown_account_type"] += 1
        log.warning("line %d: unexpected account_type %r (sent as-is)", line, text["account_type"])

    txn_id = text["transaction_id"]
    id_derived = not txn_id or bool(SCI_NOTATION_ID_RE.match(txn_id))
    if id_derived:
        # A spreadsheet turned this ID into scientific notation; the original is
        # unrecoverable. Build a STABLE key from the row's content instead, so
        # re-running the script yields the same key (a random UUID would not).
        material = "\x1f".join([
            text["account_id"], text["month"], text["account_type"], text["bank_id"],
            (row.get("standard") or "").strip(), (row.get("sameday") or "").strip(),
        ])
        txn_key = "derived-" + hashlib.sha1(material.encode()).hexdigest()[:12]
        stats.counts["derived_ids"] += 1
        log.warning("line %d: transaction_id %r unusable, derived key %s", line, txn_id, txn_key)
    else:
        txn_key = txn_id

    timestamp = event_timestamp(year, month)
    events = []
    for speed in SPEEDS:
        n = counts[speed]
        if n is None:
            stats.counts["missing_values"] += 1
            continue
        if n == 0 and not keep_zeros:
            stats.counts["zero_values_skipped"] += 1
            continue
        properties = {
            "transaction_count": n,  # numeric, so Orb can SUM it
            "speed": speed,
            "account_type": text["account_type"],
            "bank_id": text["bank_id"],
            "billing_month": f"{year}-{month:02d}",
        }
        if id_derived:
            properties["id_derived"] = True
        else:
            properties["source_transaction_id"] = txn_id
        events.append({
            "event_name": event_name,
            "external_customer_id": text["account_id"],
            "timestamp": timestamp,
            "idempotency_key": f"{year}-{month:02d}:{txn_key}:{speed}",
            "properties": properties,
        })
    return events


# --------------------------------------------------------------------------- #
# Reading
# --------------------------------------------------------------------------- #
def check_header(path: Path):
    # utf-8-sig strips the invisible BOM that Excel / Sheets exports add.
    # Without it the first column is called "﻿account_id" and every row fails.
    with open(path, newline="", encoding="utf-8-sig") as fh:
        header = next(csv.reader(fh), [])
    missing = [c for c in REQUIRED_COLUMNS if c not in [h.strip() for h in header]]
    if missing:
        raise FatalError(f"CSV is missing column(s): {', '.join(missing)}")


def scan_months(path: Path):
    """Cheap first pass over the month column, to size the backfill timeframe."""
    months = set()
    with open(path, newline="", encoding="utf-8-sig") as fh:
        for row in csv.DictReader(fh, restkey=EXTRA):
            try:
                months.add(parse_month((row.get("month") or "").strip()))
            except RowRejected:
                pass
    return months


def iter_events(path: Path, event_name: str, keep_zeros: bool, stats: Stats, rejects):
    """Stream the CSV: read, clean, dedupe. Memory stays flat except one small dict of keys."""
    seen: dict = {}
    with open(path, newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh, restkey=EXTRA)
        for row in reader:
            stats.counts["rows_read"] += 1
            line = reader.line_num
            try:
                events = clean_row(row, event_name, keep_zeros, stats, line)
            except RowRejected as exc:
                stats.counts["rows_rejected"] += 1
                rejects.writerow([line, str(exc), json.dumps(row)])
                continue
            if not events:
                stats.counts["rows_without_usage"] += 1
            for event in events:
                key = event["idempotency_key"]
                fingerprint = hashlib.sha1(json.dumps(event, sort_keys=True).encode()).hexdigest()
                if key in seen:
                    if seen[key] == fingerprint:
                        stats.counts["exact_duplicates_skipped"] += 1
                    else:
                        # Same key, different content. Orb would reject the WHOLE
                        # batch for this, so we keep the first and flag the rest.
                        stats.counts["key_conflicts_skipped"] += 1
                        rejects.writerow([line, f"key {key} already used by a row with different content",
                                          json.dumps(row)])
                    continue
                seen[key] = fingerprint
                stats.counts["events_queued"] += 1
                props = event["properties"]
                stats.queued[(event["external_customer_id"], props["speed"])] += props["transaction_count"]
                yield event


def chunks(iterable, size: int):
    it = iter(iterable)
    while batch := list(islice(it, size)):
        yield batch


# --------------------------------------------------------------------------- #
# Sending
# --------------------------------------------------------------------------- #
def describe(exc: Exception) -> str:
    status = getattr(exc, "status_code", None)
    body = getattr(exc, "body", None)
    detail = json.dumps(body)[:600] if body else str(exc)[:600]  # keep Orb's exact message
    return f"HTTP {status}: {detail}" if status else f"{type(exc).__name__}: {detail}"


def record_failure(event: dict, reason: str, stats: Stats, failed_fh):
    stats.counts["events_failed"] += 1
    stats.first_error = stats.first_error or reason
    failed_fh.write(json.dumps({"error": reason, "event": event}) + "\n")


def ingest_batch(client, batch: list, backfill_id, stats: Stats, failed_fh):
    """
    Send one batch.
      - 4xx payload error: split the batch in half and retry each half until the bad
        event is isolated. Safe because Orb de-duplicates on idempotency_key.
      - 401/403/404: configuration problem, stop the run.
      - 429 / 5xx / network: the SDK already retried with backoff (max_retries=5);
        if it still fails, dead-letter the batch and count it toward a circuit breaker.
    """
    kwargs = {"backfill_id": backfill_id} if backfill_id else {}
    try:
        response = client.events.ingest(events=batch, **kwargs)
    except (orb.BadRequestError, orb.ConflictError, orb.UnprocessableEntityError) as exc:
        if len(batch) > 1:
            middle = len(batch) // 2
            ingest_batch(client, batch[:middle], backfill_id, stats, failed_fh)
            ingest_batch(client, batch[middle:], backfill_id, stats, failed_fh)
            return
        record_failure(batch[0], describe(exc), stats, failed_fh)
        stats.consecutive_rejections += 1
        if stats.consecutive_rejections >= SYSTEMIC_FAILURE_THRESHOLD:
            raise FatalError(
                f"{SYSTEMIC_FAILURE_THRESHOLD} events in a row were rejected, which looks systemic "
                f"(e.g. timestamps older than the grace period). First error: {stats.first_error}"
            ) from exc
        return
    except (orb.AuthenticationError, orb.PermissionDeniedError, orb.NotFoundError) as exc:
        raise FatalError(f"{describe(exc)} - check ORB_API_KEY, base URL and backfill id") from exc
    except orb.APIError as exc:
        for event in batch:
            record_failure(event, f"transient: {describe(exc)}", stats, failed_fh)
        stats.counts["transient_batches_failed"] += 1
        stats.consecutive_transient += 1
        if stats.consecutive_transient >= MAX_CONSECUTIVE_TRANSIENT_BATCHES:
            raise FatalError(f"API keeps failing, stopping. Last error: {describe(exc)}") from exc
        return

    # HTTP 200. Orb says validation_failed is always empty on a 200, but we still
    # honour it: a 200 is not proof that every event was accepted.
    stats.consecutive_rejections = 0
    stats.consecutive_transient = 0
    rejected = {v.idempotency_key: v.validation_errors for v in (response.validation_failed or [])}
    for event in batch:
        key = event["idempotency_key"]
        if key in rejected:
            record_failure(event, f"validation: {rejected[key]}", stats, failed_fh)
            continue
        stats.counts["events_ingested"] += 1
        props = event["properties"]
        stats.ingested[(event["external_customer_id"], props["speed"])] += props["transaction_count"]
        if len(stats.sample_keys) < VERIFY_SAMPLE_SIZE:
            stats.sample_keys.append(key)


# --------------------------------------------------------------------------- #
# Backfill lifecycle + local state
# --------------------------------------------------------------------------- #
def file_digest(path: Path, extra: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    digest.update(extra.encode())
    return digest.hexdigest()[:16]


def make_run_key(path: Path, args) -> str:
    """Identifies one backfill run: this file, this event name, these options."""
    return file_digest(path, f"|{args.event_name}|{args.keep_zeros}|{args.replace_existing}")


def make_direct_key(path: Path, event_name: str) -> str:
    """Identifies 'this file sent straight to Orb under this event name' (options don't matter)."""
    return "direct-" + file_digest(path, f"|{event_name}")


def record_direct_run(state_path: Path, direct_key: str, ingested: int):
    state = load_state(state_path)
    state[direct_key] = {"ingested": ingested}
    save_state(state_path, state)


def check_no_direct_run(state_path: Path, direct_key: str, args):
    """
    A direct run that got events in is a NON-backfill copy of this data. Orb does not
    compare backfill events with non-backfill ones, so backfilling the same file now
    would count every event twice - unless the backfill REPLACES existing events.
    """
    entry = load_state(state_path).get(direct_key)
    if entry and not args.force and not args.replace_existing:
        raise FatalError(
            f"An earlier --mode direct run already ingested {entry['ingested']} events from this file. "
            "Backfilling the same data now would count it twice. Use --replace-existing if the "
            "backfill should replace them, or --force if you are sure."
        )


def load_state(path: Path) -> dict:
    return json.loads(path.read_text()) if path.exists() else {}


def save_state(path: Path, state: dict):
    path.write_text(json.dumps(state, indent=2))


def open_backfill(client, state_path: Path, run_key: str, start: datetime, end: datetime, args) -> str:
    """
    Orb only de-duplicates idempotency keys within a backfill; a NEW backfill will
    accept the same keys again. So this script protects itself locally:
      - same file already backfilled and closed -> refuse (unless --force)
      - same file with an open backfill (crashed run) -> resume it
    """
    state = load_state(state_path)
    entry = state.get(run_key)
    if entry and not args.force:
        if entry["status"] == "closed":
            raise FatalError(
                f"This exact file was already backfilled and closed ({entry['backfill_id']}). "
                "Running it again could double-count usage. Use --force if you really mean it."
            )
        log.info("Resuming open backfill %s (events are idempotent, re-sending is safe)", entry["backfill_id"])
        return entry["backfill_id"]
    try:
        created = client.events.backfills.create(
            timeframe_start=iso(start),
            timeframe_end=iso(end),
            replace_existing_events=args.replace_existing,
        )
    except orb.APIError as exc:
        raise FatalError(f"Could not create backfill: {describe(exc)}") from exc
    state[run_key] = {"backfill_id": created.id, "status": "open"}
    save_state(state_path, state)
    log.info("Created backfill %s for %s -> %s (replace_existing_events=%s)",
             created.id, iso(start), iso(end), args.replace_existing)
    return created.id


def close_backfill(client, state_path: Path, run_key: str, backfill_id: str):
    try:
        client.events.backfills.close(backfill_id)
    except orb.APIError as exc:
        raise FatalError(f"Could not close backfill {backfill_id}: {describe(exc)}") from exc
    state = load_state(state_path)
    state[run_key] = {"backfill_id": backfill_id, "status": "closed"}
    save_state(state_path, state)
    log.info("Close request accepted for backfill %s. Orb now reflects the usage in the "
             "background; its status becomes 'reflected' when that is done.", backfill_id)


def wait_until_reflected(client, backfill_id):
    """
    Closing a backfill is asynchronous: Orb works in the background and moves the
    backfill to 'reflected' when done. Until then Orb showed events_ingested=0 and a
    search found none of our events, so verifying earlier gives a misleading answer.
    """
    deadline = time.monotonic() + VERIFY_WAIT_SECONDS
    while True:
        bf = client.events.backfills.fetch(backfill_id)
        if bf.status == "reflected" or time.monotonic() >= deadline:
            return bf
        log.info("Backfill %s is '%s', waiting for 'reflected'...", backfill_id, bf.status)
        time.sleep(VERIFY_POLL_SECONDS)


def verify(client, backfill_id, stats: Stats, start: datetime, end: datetime):
    """Don't trust a 200 alone: ask Orb what it actually holds."""
    try:
        if backfill_id:
            bf = wait_until_reflected(client, backfill_id)
            log.info("Orb backfill %s: status=%s events_ingested=%s (this run sent %s)",
                     backfill_id, bf.status, bf.events_ingested, stats.counts["events_ingested"])
            if bf.status != "reflected":
                log.warning("Backfill is still '%s' after %ss. Orb reflects it in the background, "
                            "so check again later (events.backfills.fetch).", bf.status, VERIFY_WAIT_SECONDS)
                return
        keys = stats.sample_keys
        if keys:
            found = client.events.search(
                event_ids=keys, timeframe_start=iso(start), timeframe_end=iso(end)
            )
            found_ids = {getattr(e, "id", None) for e in found.data}
            missing = [k for k in keys if k not in found_ids]
            log.info("Search check: %d of %d sampled events found in Orb", len(keys) - len(missing), len(keys))
            if missing:
                log.warning("Not found in Orb: %s", missing[:10])
    except orb.APIError as exc:
        log.warning("Verification call failed (%s). Check the events in the Orb UI instead.", describe(exc))


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
def write_summary(stats: Stats, args, out_dir: Path, backfill_id, closed: bool, aborted: bool):
    by_account: dict = {}
    for (account, speed), n in sorted(stats.queued.items()):
        by_account.setdefault(account, {})[speed] = {
            "queued": n, "ingested": stats.ingested.get((account, speed), 0),
        }
    summary = {
        "csv": str(args.csv_path), "mode": "dry-run" if args.dry_run else args.mode,
        "backfill_id": backfill_id, "backfill_closed": closed, "aborted": aborted,
        "counts": dict(stats.counts), "first_error": stats.first_error,
        "transactions_by_account": by_account,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2))

    c = stats.counts
    print("\n=== Summary ===")
    print(f"CSV rows read:        {c['rows_read']}  (rejected: {c['rows_rejected']}, "
          f"with no usage: {c['rows_without_usage']})")
    print(f"Events queued:        {c['events_queued']}")
    if not args.dry_run:
        print(f"Events ingested:      {c['events_ingested']}")
        print(f"Events failed:        {c['events_failed']}")
    print(f"Skipped:              zero values={c['zero_values_skipped']}, missing values={c['missing_values']}, "
          f"exact duplicates={c['exact_duplicates_skipped']}, key conflicts={c['key_conflicts_skipped']}")
    print(f"Derived ids:          {c['derived_ids']}")
    print("\nControl totals (transactions) - compare these with Orb's usage view:")
    print(f"  {'account':<22}{'standard':>12}{'sameday':>12}")
    for account, speeds in list(by_account.items())[:25]:
        print(f"  {account:<22}{speeds.get('standard', {}).get('queued', 0):>12,}"
              f"{speeds.get('sameday', {}).get('queued', 0):>12,}")
    if len(by_account) > 25:
        print(f"  ... {len(by_account) - 25} more accounts in summary.json")
    if not args.dry_run:
        diff = sum(stats.queued.values()) - sum(stats.ingested.values())
        print(f"\nQueued minus ingested transactions: {diff:,}  (0 means everything queued was accepted)")
    print(f"\nFiles in {out_dir}/: summary.json, rejected_rows.csv, failed_events.jsonl")


def run(args, out_dir: Path) -> int:
    path = Path(args.csv_path)
    check_header(path)
    months = scan_months(path)
    if not months:
        raise FatalError("No row has a valid month, nothing to send")
    start = min(month_bounds(*m)[0] for m in months)
    end = max(month_bounds(*m)[1] for m in months)

    client = None
    if not args.dry_run:
        api_key = os.environ.get("ORB_API_KEY")
        if not api_key:
            raise FatalError("Set the ORB_API_KEY environment variable (use your SANDBOX key)")
        # max_retries=5: the SDK retries connection errors, 408, 409, 429 and 5xx with backoff.
        client = orb.Orb(api_key=api_key, max_retries=5,
                         base_url=args.base_url or os.environ.get("ORB_BASE_URL"))

    stats = Stats()
    backfill_id, closed, aborted = None, False, False
    with open(out_dir / "rejected_rows.csv", "w", newline="") as rej_fh, \
         open(out_dir / "failed_events.jsonl", "w") as failed_fh:
        rejects = csv.writer(rej_fh)
        rejects.writerow(["line", "reason", "row_json"])
        events = iter_events(path, args.event_name, args.keep_zeros, stats, rejects)

        if args.dry_run:
            with open(out_dir / "events_preview.jsonl", "w") as preview:
                for event in events:
                    preview.write(json.dumps(event) + "\n")
            log.info("Dry run: nothing sent. See %s", out_dir / "events_preview.jsonl")
        else:
            state_path = out_dir / "state.json"
            run_key = make_run_key(path, args) if args.mode == "backfill" else None
            direct_key = make_direct_key(path, args.event_name)
            try:
                if args.mode == "backfill":
                    check_no_direct_run(state_path, direct_key, args)
                    backfill_id = open_backfill(client, state_path, run_key, start, end, args)
                for number, batch in enumerate(chunks(events, args.batch_size), start=1):
                    ingest_batch(client, batch, backfill_id, stats, failed_fh)
                    log.info("batch %d done (%d ingested, %d failed so far)", number,
                             stats.counts["events_ingested"], stats.counts["events_failed"])
                if args.mode == "backfill":
                    if stats.counts["events_failed"] == 0:
                        close_backfill(client, state_path, run_key, backfill_id)
                        closed = True
                    else:
                        log.warning(
                            "Backfill %s left OPEN because some events failed. Fix the cause and re-run "
                            "the same command to resume, or discard it with "
                            "client.events.backfills.revert('%s').", backfill_id, backfill_id)
            except FatalError as exc:
                log.error("%s", exc)
                aborted = True
            if args.mode == "direct" and stats.counts["events_ingested"]:
                record_direct_run(state_path, direct_key, stats.counts["events_ingested"])
            if args.verify and not aborted and (closed or args.mode == "direct"):
                verify(client, backfill_id, stats, start, end)

    write_summary(stats, args, out_dir, backfill_id, closed, aborted)
    c = stats.counts
    if aborted or c["events_failed"]:
        return 1
    if c["rows_rejected"] or c["key_conflicts_skipped"]:
        return 2
    return 0


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Send the payments CSV to Orb as usage events.")
    p.add_argument("csv_path")
    p.add_argument("--event-name", default="payment_transactions")
    p.add_argument("--mode", choices=["backfill", "direct"], default="backfill",
                   help="backfill (default) is needed for timestamps older than the grace period")
    p.add_argument("--batch-size", type=int, default=100)
    p.add_argument("--keep-zeros", action="store_true", help="also send events whose count is 0")
    p.add_argument("--replace-existing", action="store_true",
                   help="backfill replaces ALL existing events in the timeframe (default: add only)")
    p.add_argument("--dry-run", action="store_true", help="build events, write a preview, send nothing")
    p.add_argument("--verify", action="store_true", help="after sending, ask Orb what it holds")
    p.add_argument("--force", action="store_true", help="ignore the local 'already backfilled' guard")
    p.add_argument("--out-dir", default="orb_ingest_output")
    p.add_argument("--base-url", default=None, help="override API base URL (default: SDK default)")
    return p.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # silence one line per HTTP request
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        return run(args, out_dir)
    except FatalError as exc:
        log.error("%s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
