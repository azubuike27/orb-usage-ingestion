# Orb usage ingestion: payments CSV

Reads the sample payments CSV, cleans it, and sends it to Orb's ingestion API with the
official Python SDK (`orb-billing`). Built for the Orb TSE technical exercise.

## Run it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

read -s ORB_API_KEY && export ORB_API_KEY      # paste your SANDBOX key, press Enter (nothing is shown)
                                               # lasts for this terminal window only; never commit it

# 1. Look before you send: builds the events, writes a preview, sends nothing, needs no key
python ingest_orb_events.py sample_data.csv --dry-run

# 2. Send for real (backfill mode is the default, see "Why backfill")
python ingest_orb_events.py sample_data.csv --verify

# Optional: see the raw rejection message for old timestamps
python ingest_orb_events.py sample_data.csv --mode direct
```

Tests (they use a local mock of the API, no key needed): `python -m unittest -v test_ingest.py`

Use the **same `--out-dir`** (the default, `orb_ingest_output/`) for every run against the same
Orb account. The "already sent" safety checks are kept in its `state.json`.

### Rehearse without a key

`mock_orb_server.py` is a small pretend Orb that runs on your computer and follows the rules in
Orb's docs (grace period, required fields, backfill create -> ingest -> close). It is a
simulation, not Orb: it proves the script's logic, not how the real sandbox behaves.

```bash
python mock_orb_server.py                       # terminal 1
export ORB_API_KEY=fake-key                     # terminal 2
python ingest_orb_events.py sample_data.csv --verify \
    --base-url http://127.0.0.1:8080/v1 --out-dir orb_ingest_output/mock
```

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
  it already closed (`--force` overrides). It also refuses to backfill a file that an earlier
  `--mode direct` run already got in, because Orb does not compare backfill events with normal
  ones and would count them twice (`--replace-existing` or `--force` override).
  The guard only protects one machine, because `state.json` is local and is not in the repo.
  Running again against the same sandbox from another machine creates a second backfill. Use
  `--replace-existing`, or revert the first backfill, before you do.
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

- Verified locally: cleaning and control totals on the real sample (cross-checked with separate
  code), and all failure paths against a **local mock** of the API (25 tests).
- Verified in the Orb sandbox (next section): the grace period, the backfill flow, that all
  81 events were accepted and can be found by search, and that Orb's Home page shows 81 events
  ingested.
- Deliberately not done: per-customer usage in the Orb screens (see the last bullet below).

## What I found in the sandbox

- **Setup.** The key worked with the SDK's default address. The sandbox held one customer
  (`demo_customer`) and two generic metrics ("Count distinct" on `function_compute`, and
  "Count all events"). None of the CSV accounts existed, and no metric used `payment_transactions`.
- **The direct run (`--mode direct`) was rejected, as expected.** Orb's message: "Event timestamp
  2026-02-15T00:00:00+00:00 must be later than 2026-12-07T17:48:20.793085+00:00 based on account
  grace period. To ingest an event older than the account grace period, create a backfill". The
  cutoff was exactly 12 hours before the run, so the grace period is **12 hours**. Nothing was
  ingested, and the script stopped after 10 rejected events. The SDK retried some requests
  (1 second apart) along the way. I did not find out why.
- **The backfill run worked.** Orb accepted the backfill (1 Feb to 1 Mar 2026) and all 81 events,
  with 0 failures.
- **Closing a backfill is asynchronous.** Right after closing, Orb reported status `pending`,
  `events_ingested` 0, and a search found 0 of 81 events. Within about six minutes the status was
  `reflected`, `events_ingested` was 81, and the search found the events. They are stored under
  their external customer ID (for example `acme`) with no Orb customer attached, because those
  customers do not exist. `--verify` now waits for `reflected` before it searches.
- **In the Orb screens.** Home shows 81 events ingested, the Backfills page lists the backfill
  as Reflected, and the Customers page still lists only `demo_customer`.
- **Not done on purpose: creating customers and a metric.** The brief asks only for sending
  events. As I read Orb's docs, showing per-customer usage would need customers, a subscription
  that was active in February (so back-dated, which would also create back-dated invoices), a
  plan and price, and a metric that sums `transaction_count`. That changes the sandbox well
  beyond the brief, so I describe it as the next step instead.

## Assumptions

The brief and the data leave several things open. These are the choices I made and what would
change if I am wrong. Items marked **(open)** are unconfirmed and are questions for Orb.

| # | Assumption | If it is wrong |
|---|---|---|
| 1 | `standard` and `sameday` are **counts of payments**, not money amounts **(open)** | The metric and price change, and a currency property would be needed. |
| 2 | The usage belongs to **February 2026**, not to "the past month" counted from today **(open)** | Events would be stamped with today's date instead. That avoids backfill but bills February's usage in the current month. |
| 3 | The CSV has only a month, so the timestamp is the **midpoint of that month, UTC** | With calendar-month billing periods, any time inside the month gives the same invoice. A time outside it moves usage to another period. |
| 4 | `account_id` is the customer's **external customer ID** | If these are Orb's own customer IDs, the script would need to send `customer_id` instead. |
| 5 | **Blank = unknown, not zero.** No event is sent for it, and zeros are not sent either **(open)** | The invoice total is the same either way. It only matters if a blank hid real usage, which would under-bill. |
| 6 | In a **short row** the single value is `standard` and `sameday` is missing **(open)** | Usage would be attributed to the wrong speed. |
| 7 | One event per row **per speed**, named `payment_transactions`, with `transaction_count` summed **(open)** | If a metric expects another event name or property, usage shows as zero. Checked: the sandbox's two metrics do not use this event name, so a SUM metric on `transaction_count` would be needed to show transaction totals. |
| 8 | Sandbox customers for these accounts exist and have subscriptions covering February | **Checked: they do not exist** (only `demo_customer` does). Events were still accepted and are searchable by external customer ID. Per-customer usage can only show once customers and subscriptions are created. I did not create them (see "What I found in the sandbox"). |
| 9 | The sandbox grace period is the default 12 hours, and a backfill for February is allowed | **Confirmed in the sandbox:** the grace period is 12 hours, and the backfill for February was accepted. |
| 10 | A backfill **adds** to existing events (`replace_existing_events` is off) | If the sandbox already holds February events for these customers, Orb's totals will be higher than the control table. Replacing would delete those events. |
| 11 | One `transaction_id` was corrupted to `8.90E+08` by a spreadsheet, so its key is derived from the row's content **(open)** | If the sheet's underlying number is 889,747,000, that equals `889747e3`, which fits the 8-character format of the other IDs. That is my inference and I have not changed the data. If confirmed, correct that cell in the CSV and the key becomes `2026-02:889747e3:<speed>`. |
| 12 | Values that repeat across customers (1029 three times, 114, 27 and 39 twice) are **real**, not copy-paste errors **(open)** | Usage would be over-counted for those rows. The script neither changes nor flags them. |
| 13 | The "health-tech startup" story is context only, and the script does not depend on it **(open)** | None for the script. It may matter for how the use case is described. |
