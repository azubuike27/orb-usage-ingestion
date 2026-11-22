# Orb usage ingestion: payments CSV

Reads the sample payments CSV, cleans it, and sends it to Orb's ingestion API with the
official Python SDK (`orb-billing`). Built for the Orb TSE technical exercise.

## Run it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

export ORB_API_KEY="<your SANDBOX key>"       # never commit this

# 1. Look before you send: builds the events, writes a preview, sends nothing, needs no key
python ingest_orb_events.py sample_data.csv --dry-run

# 2. Send for real (backfill mode is the default, see "Why backfill")
python ingest_orb_events.py sample_data.csv --verify

# Optional: see the raw rejection message for old timestamps
python ingest_orb_events.py sample_data.csv --mode direct
```

Tests (they use a local mock of the API, no key needed): `python -m unittest -v test_ingest.py`

## What one event means

Each CSV row is a **monthly total** for one account, bank and account type, with two counts:
`standard` and `sameday`. Each row becomes up to two events, one per speed.

| Field | Value | Why |
|---|---|---|
| `event_name` | `payment_transactions` | My choice. Change with `--event-name`. |
| `external_customer_id` | `account_id` | Orb accepts external IDs even before the customer exists; events attach once a customer with that ID is created. |
| `timestamp` | Midpoint of the month, UTC (`2026-02-15T00:00:00Z`) | The CSV only has a month. Orb's docs recommend the midpoint for usage reported in aggregate. It stays inside the month even if a customer's timezone moves the period boundary. |
| `idempotency_key` | `2026-02:<transaction_id>:<speed>` | Unique per event, stable across re-runs. |
| `properties.transaction_count` | integer | **The billable quantity.** Must be numeric so Orb can aggregate it. |
| `properties` (other) | `speed`, `account_type`, `bank_id`, `billing_month`, `source_transaction_id` | Lets prices or reports split by speed, bank or account type later. |

**One event is not one transaction.** Each event carries many. The Orb metric must be
`SUM(transaction_count)`. A COUNT metric would count events and under-bill massively.

Alternative I considered: one event per row with two numeric properties (`standard`,
`sameday`) and two metrics. Simpler, but adding a third speed later means changing the
event shape. One event per speed keeps the shape stable.

## Why backfill

Orb rejects events with a timestamp older than the account's grace period (12 hours by
default, configurable per account). The sample data is from February, so a plain loop
would be rejected. The default mode uses Orb's backfill flow:
create backfill, ingest with `backfill_id`, close backfill.

Stamping events with today's date would make them "succeed" but bill February usage in
the wrong period. The script deliberately has no such shortcut.

## Cleaning rules

| Situation | What happens |
|---|---|
| `"1,290"` | Read as 1290. Commas are accepted only as thousands separators; `"1,5"` is rejected rather than silently becoming 15. |
| Blank cell | Treated as **unknown, not zero**. No event for that speed. |
| Short row (missing trailing field) | The missing field is `sameday`. Counted as unknown, same as blank. |
| `0` | Skipped by default (adds nothing to a SUM). `--keep-zeros` sends them. |
| Not a number, extra fields, bad month | The **whole row** is rejected, so a row is never half-billed. Written to `rejected_rows.csv`. |
| `transaction_id` like `8.90E+08` | A spreadsheet corrupted it. The key is built from a hash of the row content, so it is the same on every run. The event is tagged `id_derived: true`. |
| Same key, same content | Skipped as a duplicate. |
| Same key, different content | First one wins, the rest go to `rejected_rows.csv`. Orb rejects a whole batch for this. |
| UTF-8 BOM in the header | Handled (`utf-8-sig`). |

## Failure handling

- **Payload error (HTTP 400/409/422):** the batch is split in half repeatedly until the bad
  event is isolated. Good events still go through, bad ones go to `failed_events.jsonl`.
  Safe because Orb de-duplicates on `idempotency_key`.
- **429 / 5xx / network:** the SDK retries with backoff (`max_retries=5`). If it still fails,
  the batch goes to `failed_events.jsonl`. Three dead batches in a row stops the run.
- **401 / 403 / 404:** stops immediately (wrong key, URL or backfill id).
- **Systemic rejection:** 10 single events rejected in a row stops the run, so a wrong
  assumption (like old timestamps) does not hammer the API.
- **Backfill is closed only if every event succeeded.** Closing applies the data to usage and
  invoices, so partial data is left open. Re-run the same command to resume it, or revert it.
- **Re-run guard.** Orb only de-duplicates keys inside one backfill, so a *new* backfill may
  accept the same keys again. The script keeps `state.json` and refuses to re-backfill a file
  it already closed (`--force` overrides).
- **Crash halfway:** just re-run. Same keys, same backfill, nothing duplicates.

## Outputs and exit codes

Files in `orb_ingest_output/`: `summary.json`, `rejected_rows.csv`, `failed_events.jsonl`,
`events_preview.jsonl` (dry run), `state.json`.

The summary prints **control totals** per account and speed. Compare them with the usage
Orb shows for each customer: that is the real proof the data landed.

| Code | Meaning |
|---|---|
| 0 | Everything sent, nothing rejected |
| 1 | API failures or aborted run |
| 2 | All valid rows sent, but some rows were rejected. Not "all good" for billing. |

## Scaling

The CSV is streamed row by row. Memory holds one small dict of keys for de-duplication, not
the whole file. Events go out in batches (`--batch-size`, default 100). For millions of
rows the next steps would be: a thread pool over batches, a durable queue instead of a CSV,
and metrics on rejected and failed counts.

## What is and is not verified

- Verified: cleaning and control totals on the real sample (cross-checked with separate
  code), and all failure paths against a **local mock** of the API (21 tests).
- **Not verified against live Orb.** Please confirm in the sandbox:
  - the grace period value and whether backfill accepts a February timeframe for these customers
  - whether `replace_existing_events` should be on (default is add-only)
  - whether `--verify` shows backfilled events (it may need the backfill closed first)

## Questions for Orb

1. Short rows: is the single value `standard`, `sameday`, or unknown?
2. Is `payment_transactions` with `SUM(transaction_count)` the shape you expect, or do you want
   one event per row?
3. The brief says health-tech but the data is payments. Intentional?
