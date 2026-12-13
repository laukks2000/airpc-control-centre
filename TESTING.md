# Testing the hourly sync

**Nothing here has been tested.** The changes on branch `hourly-repair` were checked by reading the code, `ruff` and a
syntax check only. `engine/tests/test_local.py` and `engine/app.py selftest` were not run. One test fixture changed:
in `check_lines_fail` the fake detail now carries `dockey`, because a detail must name the record that was asked for.

Finding IDs are from the *Ninamaju ERP Hourly Sync Handover, Edition 2*. Its line numbers belong to older files, so
code is named by function below. **Already fixed in code** means it was fixed before this branch.

Run tests that write or delete on fake storage or a disposable copy, never on production tables.

## Do first

1. `uv run python engine/tests/test_local.py`
2. `uv run python engine/app.py selftest`
3. Two simultaneous starts on the real ADLS account (E10). The lock relies on a conditional rename that has never run.
4. On a test schema, push one short file for a line table without a row id (D04, D05). The replace has never run on Delta.

## Findings

### Controller (`engine/app.py`)

| ID | Status | Function changed | Acceptance test to run later |
|---|---|---|---|
| A01 | Still open (part fixed here: `today` is accepted) | `DATE`, `clean` | Select yesterday to today. All workers use the same two Malaysia dates. Each worker still resolves the words itself, so try a run that crosses midnight. |
| A02 | Still open | — | `2026-02-30` and `date_to=auto` are rejected before a worker starts; `auto` stays valid for `history_start`. |
| A03 | Still open | — | Submit 12 December to 11 December: input error, zero ERP calls (see E04). |
| A04 | Still open | — | Send `true` as a Boolean, then as text. Boolean is kept; text is rejected with a clear error. |
| A05 | Still open | — | Chunk size 0 is rejected. 501 changes at chunk size 500 stage two batches. |
| A06 | Still open | — | A comma alone is rejected; `customer` chosen twice runs once. Test command-line runs separately. |
| A07 | Already fixed in code (found by reading) | — | Give a test child table a custom file name. The controller asks for the catalog name. |
| A08 | Fixed here (through E26) | `_sync_module`, `main` | Force every detail call to fail: job fails, module is not published. |
| A09 | Still open | — | Make the worker executable unavailable: nonzero result, no success message, cause recorded. |
| A10 | Still open | — | Keep two redacted logs under separate run IDs with times and exit codes; read both after the next run. |
| A11 | Still open | — | Write numbered log lines while polling: each arrives exactly once. |
| A12 | Still open | — | Post an empty JSON list: HTTP 400, clear message, no new process. |

### Sync engine (`engine/erp_sync.py`)

| ID | Status | Function changed | Acceptance test to run later |
|---|---|---|---|
| E01 | Fixed here for `/` (probed on the live ERP); space, `+` and non-ASCII still unverified | `sigv4_headers` | A code with `/` returns the right record. Run one code with a space, `+` and a non-ASCII letter each: the correct key and lines come back. |
| E02 | Still open | — | Valid empty page, blank body, missing detail: only the valid empty page ends a list. Also check that a blank reply to a delete lookup does not delete. |
| E03 | Still open | — | A short middle page with a larger total: deletion is blocked until every expected key is accounted for. |
| E04 | Still open | — | Reversed dates are rejected at every entry point; a repeated full page ends in a clear error after a bounded number of calls. |
| E05 | Still open | — | An old record on a later page and one 61 days ahead are both found; compare with a trusted export. |
| E06 | Still open | — | Change a quantity from 10 to 7. Does the ERP change a header field? If not, the lines need their own reconcile (`recheck_days` covers recent dates only). |
| E07 | Fixed here | `split_keys`, `plan_changes`, `_sync_module` | The four comparison cases (absent, null hash, different, matching) are counted apart; forced re-checks are counted apart; the total queued adds up. |
| E08 | Still open (every disappeared key is looked up before deletion; the 90% guard is unchanged) | — | 100 old keys, 90 different new ones: unexpected losses are blocked before writing. |
| E09 | Fixed here | `convert`, `to_arrow` | `1234567890123456789` and the largest valid value survive a Parquet round trip; an overflow fails the table and stores no NULL. |
| E10 | Fixed here | `take_lock`, storage `create` / `replace` | Two simultaneous starts: only one proceeds. A lock older than 24 h is replaced by one of two competing runs. |
| E11 | Fixed here | `write_lock`, `release_lock`, `merge` | An older worker finishes after its replacement took the lock: the replacement keeps its lock. |
| E12 | Still open | — | Two updates to one key staged in the same second: the later one wins. |
| E13 | Fixed here | `merge` | Run twice without edits: the row count is the file's real row count. Compare rows with unique keys. |
| E14 | Still open | — | Remove a child file from a disposable copy: publication is blocked until it is rebuilt or restored. |
| E15 | Already fixed in code | — | Stage an order, stop before merge, delete it in the test ERP. Neither header nor lines return. |
| E16 | Still open | — | Stage an older edit, then run a one-day scan: rows outside that day are unchanged; each batch has an owner run. |
| E17 | Still open | — | A duplicate key and an empty key each stop the run before anything destructive. |
| E18 | Fixed here | `_sync_module` | The list gives one of two child arrays: the detail is fetched; if that fails, both stored sets of lines survive. |
| E19 | Already fixed in code | — | Move a test order outside the window. It is looked up by key; reconcile both dates. |
| E20 | Still open | — | Change a customer branch with the header unchanged: an undated module has a way to notice. |
| E21 | Fixed here | `_sync_module` | Return no record: the key fails and stored data stays. A real record with an empty line list is accepted. |
| E22 | Fixed here | `_sync_module` | Ask for key A, return key B: rejected, neither record changes. |
| E23 | Still open (a detail that leaves out a whole child array is also still saved with no lines) | — | Return one of three lines: compare keys, counts and quantities with a trusted source before replacing. |
| E24 | Fixed here | `_sync_module`, `main` | 88 failures: saved and failed are reported apart and the job fails. The progress bar counts attempts. |
| E25 | Fixed here | `fail_causes`, `_sync_module` | Mixed failures are grouped by cause per module; retry keys stay in `_retry/`. Redact logs before sharing. |
| E26 | Fixed here | `_sync_module`, `main` | Total and partial failure: nonzero exit, the incomplete module is not published. |
| E27 | Fixed here | `read_retry`, `write_retry`, `_sync_module` | Fail a record and move the date window: it stays queued until header and lines are saved. |
| E28 | Still open | — | Connection check uses a unique path; a neighbouring file in the test folder survives. |
| E29 | Already fixed in code | — | ERP full on the first of three modules: publish none. After one success, only that one may qualify. |

### Databricks loader (`engine/databricks_load.py`)

| ID | Status | Function changed | Acceptance test to run later |
|---|---|---|---|
| D01 | Still open | — | Two equal-sized sets of unrelated keys: unexpected losses are blocked before writing. |
| D02 | Still open | — | Omit a required column in a test schema: stop before changing any table. |
| D03 | Still open | — | Duplicate and null keys on both sides; two orders reusing a line key are told apart. |
| D04 | Fixed here | `merge_one` | One unkeyed line against 100 target lines: only that parent's lines are replaced. |
| D05 | Fixed here | `merge_one` | Make the replace fail: the last complete version is still there. |
| D06 | Fixed here | `merge_one` | A newer Firebird header with a NULL hash, then a file without `_row_hash`: the existing row is protected or the table stops. |
| D07 | Fixed here | `running_now` | An absent path proceeds; any other failed lookup stops the push. Check the real Databricks error text for an absent path. |
| D08 | Fixed here (never run on a notebook) | `load`, `NotebookStorage` | Two competing notebook loads: one holds the table until its last write ends. |
| D09 | Still open | — | Remove one explicitly requested file: failure, no receipt. For ALL, compare with the expected list. |
| D10 | Fixed here | `merge_files` | Add an unrelated file: it is reported and not loaded; missing tables are reported. |
| D11 | Fixed here | `merge_files` | A merge raises an exception with no message: table name, error type and job failure survive. |

### Performance (counted apart from the 52 findings)

| ID | Status | Function changed | Measurement or experiment |
|---|---|---|---|
| P01 | Still open | — | Record task start, end and time waiting to publish. |
| P02 | Still open (pause kept on purpose) | — | Record delay, requests and retries. Keep the pause until the ERP owner confirms spare capacity. |
| P03 | Still open (kept on purpose) | — | Measure connection setup and idle ERP sessions before reusing connections. |
| P04 | Still open | — | Record bytes and read time of the whole-file download used for hash compare. |
| P05 | Still open | — | Compare changed rows, total rows, bytes written and merge time. |
| P06 | Still open | — | Time the customer, account and batch listings. |
| P07 | Still open (fewer records queued: null-hash keys are no longer refetched; E18 adds lookups for partial list rows) | — | Count queued records, requests, saves, failures and retries. |
| P08 | Fixed here (unchanged files are skipped before counting) | `merge_files` | Measure startup, row counting and merge time apart. |
| P09 | Fixed here | `has_receipt`, `merge_files` | First push, repeat, and a run after the receipts expire: check the target of every skip. |

The `compare` time printed per module includes the one-at-a-time ERP lookups for keys that disappeared from the list.

## Added by this work (not in the handover)

- **Retry queue.** A queued key the ERP says it no longer has is dropped. A queued null-hash key waits for a backfill.
- **Backfill.** `--backfill-null-hash N` fetches at most N null-hash keys per table, lowest key first (numeric keys in
  number order, text codes in alphabetical order). Documents are reached only inside the date window.
- **Null-hash records are not refreshed** by a normal run, not even by `recheck_days`. Edit a Firebird-imported order
  in the test ERP and confirm the edit appears only after a backfill.
- **Publication group.** With salesorder, deliveryorder or salesinvoice missing or failed, none of the three is pushed.
  Check both the command line and the web form with more than one task.
- **Receipts.** An unchanged file is skipped; it loads again after 24 h, with `--force`, after a failed push, or when
  the target or workspace differs.
- **Replace per parent** collects the parent keys into the running process. Try a large short file.
- **Crashed run.** Its `RUNNING` file blocks the table for 24 h, about 23 hourly runs, unless someone deletes it.

## Business data scenarios (handover pages 9 to 11)

Use synthetic records in the test company. For each case note the source key and expected result, run once, check Azure
and Delta, then run again without changes. Check headers and lines.

| Case | Set up | Pass condition, or what to flag |
|---|---|---|
| 01 New order | An order dated today with two lines; note all keys | One header, two lines, quantities and units agree; a repeat adds no duplicates. |
| 02 Header edit | Change one visible header field | The record updates once and keeps its two lines. |
| 03 Line-only edit | Change a quantity from 10 to 7, no header edit | Quantity 7 is recorded. If the header hash does not change, flag it and test a detail re-check. |
| 04 Cancellation | Cancel a test invoice linked to an order | Status and order balance match the ERP. A cancellation is not a deletion. |
| 05 Moved date | Move one document outside the scan, with enough rows to pass the count check | The valid document is not deleted. Reconcile a period covering both dates. |
| 06 Special code | A plain customer code, one with a space or plus, and a real empty detail list | The response key matches. A missing list and an empty list are treated differently. |
| 07 Old order fulfilled today | A 50-unit order dated 5 November, fulfilled 10 November; scan 9 to 10 November | With a full transfer, 0 units remain (20 transferred leaves 30). If the report is stale, re-read the order by key or widen the period. |

### Data checks in Databricks

Read-only. Replace `test_catalog.test_schema` with the real names and confirm the columns first.

```sql
-- 1. customer keys and hashes: total = unique codes, no null codes; explain missing hashes
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT code) AS unique_codes,
       SUM(CASE WHEN _row_hash IS NULL OR _row_hash = '' THEN 1 ELSE 0 END) AS missing_hashes
FROM test_catalog.test_schema.customer;

-- 2. duplicate or null order keys: no rows. Repeat on dtlkey in salesorder_sdsdocdetail
SELECT dockey, COUNT(*) AS copies FROM test_catalog.test_schema.salesorder
GROUP BY dockey HAVING COUNT(*) > 1 OR dockey IS NULL;

-- 3. lines without an order: zero (this cannot see a missing set of lines)
SELECT COUNT(*) AS orphan_lines
FROM test_catalog.test_schema.salesorder_sdsdocdetail AS l
LEFT JOIN test_catalog.test_schema.salesorder AS h ON l._parent_key = h.dockey
WHERE h.dockey IS NULL;

-- 4. one known order, line by line (use its numeric key); compare each line and unit with the ERP
SELECT _parent_key, dtlkey, qty, uom, offsetqty
FROM test_catalog.test_schema.salesorder_sdsdocdetail
WHERE _parent_key = 12345 ORDER BY dtlkey;
```

For transfers, also check `fromdoctype`, `fromdockey` and `fromdtlkey` on the invoice or delivery lines.

### Failure and recovery

Rehearse on isolated data.

| Failure to simulate | Expected behaviour | Recovery check |
|---|---|---|
| Bad signature or malformed details | Module fails, good staged rows kept, not pushed | Fix, run again, compare the failed rows and lines; no duplicates or blank replacements. |
| Interrupted extraction (Stop after a batch) | The job ends and the lock clears | Restart with the same settings; staged files reduce repeat requests; check final totals. |
| Databricks unavailable after Azure saved | The job reports failure | Retry without editing the ERP: the same file is loaded even with no new records. |
| Missing file or short list | Missing requested files fail (D09, still open); if a count is below the guard, inspect the target first | Check permissions, paging and earlier totals. Never lower the guard to get a green run. |
| Second run starts early | The controller answers HTTP 409; a command-line run is refused by the lock | Check the running job first. Do not start a second app or remove a live lock. |
| Receipt expires or target changes | A recent receipt can hide a direct edit in Delta | After 24 h, or with `--force` on the test target, confirm the files are examined again. |

A failed run may still have published some tables. Keep affected reports on the last verified data until related tables
agree.

## Release checklist (handover page 12)

Proposed targets, not yet measured on the live system: 15 to 30 minutes preferred, 45 minutes trial limit, next start at
60 minutes. Measure from start to final publication; record the first enrichment run apart.

- [ ] **Timing.** At least three complete steady runs, including a busy period, plus one after the 24 h receipts
      expire. Each finishes within 45 minutes without slowing staff. Investigate any overrun first.
- [ ] **Correctness.** Every module and file checked, including skips by receipt. Missing lines, duplicate keys and
      unexplained failures resolved. Business scenarios run and open findings reviewed.
- [ ] **Coverage.** Agreed how soon older edits and line-only changes must appear. A separate reconcile of older open
      orders, transfers and missed days tested. If every historical edit must appear hourly, hold until a verified
      change feed or similar covers it.
- [ ] **Ownership.** One always-on host and operator. Credentials work unattended, the host stays awake, no other
      writer runs. Alerts for busy, failed and overdue runs (nothing here schedules or monitors).

If a scheduled run fails:

1. **Contain.** Pause new starts, check the job, keep redacted logs, flag affected reports. A stale lock can last 24 h;
   confirm its owner before any cleanup.
2. **Recover.** Reconcile the missed dates in a controlled run. Retry only Databricks after confirming the Azure files
   are complete. Check the affected keys again.
3. **Roll back.** Stop, restore the previous code and settings. Reverting code does not undo data: have the data owner
   restore verified Azure or Delta versions if needed.
