# firebird-sync

Firebird → `erp_raw` (Parquet on Azure Data Lake), run on Ninamaju's Windows server. One full historical load, then an
incremental run every 5–10 minutes and a nightly reconcile. It **reads** Firebird and **writes** the same 135-file
`erp_raw` that `engine/erp_sync.py` writes, through `erp_core.py`: a copy of erp_sync's staging, merge, lock and type code.

Everything new is in this folder, so it can be copied to the server on its own.

## What goes on the server

This folder, and nothing else (`tests/` optional). It imports nothing from `engine/`; `erp_core.py` and `erp_catalog.json` are
copies. No ERP call is made, and no ERP key, Databricks token or `engine/` file is needed there.

Python 3.12 (64-bit) with: `pyarrow azure-identity azure-storage-file-datalake firebird-driver==2.1.2`
(the pilot's pin). With uv: `uv run --with firebird-driver==2.1.2 python firebird_sync.py ...` from the repo's environment.
The 64-bit Firebird client (`fbclient.dll`, Firebird 3/4/5 in `Program Files\Firebird`) must be installed.

## Settings: `site.json`

Copy `site.example.json` to `site.json` (git-ignored; it holds a host, a database path and a login **name**, no secret).

| Key | Meaning |
|---|---|
| `allowLiveRead` | master switch. Anything that connects to Firebird refuses unless it is `true` |
| `firebirdHost`, `firebirdPort`, `firebirdDatabase` | the server and the exact database path (the server must report the same path) |
| `readerUser` | the DBA's dedicated non-admin reader (SYSDBA, ADMIN, PUBLIC are refused) |
| `readerSecretPath` | file made by `protect_reader.py` (Windows DPAPI: only this Windows user on this computer can read it). Absent → hidden prompt on a terminal |
| `storageAccount`, `storageContainer` | `ninamaju` / `erp` |
| `storageTenantId`, `storageClientId`, `storageCertificatePath` | all three: certificate sign-in (the server). None: `az login` (a developer machine) |
| `erpRawPath` | `erp_raw`. Never `firebird_pilot` |
| `mapPath` | `firebird_map.json` |
| `marker_epoch_tz` | what `LASTMODIFIED` counts: `epoch` (UTC time of value 0), `unit` (`s` or `ms`), `utcOffsetHours` (server clock minus UTC). **No default: a run refuses without it.** Ask the DBA, then check with an order edited at a known time |
| `timestampUtcOffsetHours` | shift applied to Firebird timestamps to get UTC. Default 0: the earlier one-time import wrote them unshifted into the API's `...Z` text. Verify |
| `overlapSeconds` (600), `pageSize` (5000), `recheckDays` (1), `deleteGuardPct` (90) | as in the brief |

## One-time set-up on the server

```
uv run python protect_reader.py C:\ProgramData\AirpcSync\reader.secret      # hidden prompt; never an argument
uv run python firebird_sync.py --check-map                                  # offline: map valid? which entries are VERIFY?
uv run python firebird_sync.py --map-report                                 # live, read-only: column differences per table
```

`--map-report` prints, per table:

```
salesorder  <-  SL_SO  (header, marker=LASTMODIFIED)
    in erp_raw, not in Firebird (NULL on updated rows): a, b, c
    in Firebird, not in erp_raw (added as new columns): zz_new
    PROBLEM: marker column LASTMODIFIED not found in Firebird
salesorder_sdsdocdetail  <-  SL_SODTL  (line, marker=-)  -> identical columns
```

## Commands

```
uv run python firebird_sync.py --config site.json full --tables ALL                       # or --tables salesorder,customer
uv run python firebird_sync.py --config site.json full --tables salesorder --accept-missing salesorder
uv run python firebird_sync.py --config site.json incremental                             # every 5-10 minutes
uv run python firebird_sync.py --config site.json reconcile                               # nightly, off-peak
```

* `full` does not start while a selected table is marked `"verify": true`, has a PROBLEM, or has erp_raw columns that are
  missing in Firebird and not listed in `--accept-missing`. It says why.
* `incremental` and `reconcile` need a finished `full` for the table (its state file) and skip a table whose lock is held.
* Per table the run prints: rows read (+ lines), inserted, updated (hash changed), unchanged, deleted, seconds.
  Exit code 0 = every table fine, 1 = a table failed or stopped, 2 = the full load was refused.

## How it works

* Per erp_raw header table with its line tables, under `_staging/<table>/RUNNING` (the lock erp_sync uses).
* **Firebird is open only while a page is read** (one `READ ONLY` `SNAPSHOT` transaction, `lock_timeout 0`, always rolled
  back, then closed) and is closed before any Azure call. Each page is the header rows and **all their lines** read in that one
  transaction, so header and lines agree.
* Rows → erp_raw types (`es.convert`) → `_row_hash` → compared with the stored hash → only changed rows go to `_staging`
  (`es.save_chunk`) → `es.merge()` replaces changed keys and all their lines, and deletes confirmed keys.
* `erp_raw/_state/<table>.json` = `{cutoff, last_full, run_id, mode}`, created if absent the first time, then replaced only
  if unchanged since read (ETag / If-Match). A run that fails before the merge leaves it untouched; a conflict stops that table.
* **full / reconcile**: read every row by key (keyset paging), compare, delete what Firebird no longer has (behind
  `deleteGuardPct`). `cutoff = U - overlap`, where `U` is Firebird's own `CURRENT_TIMESTAMP`, read once before any row.
* **incremental**: tables with a marker read `[cutoff - overlap, U)` paged by `(LASTMODIFIED, key)` with a strictly moving
  cursor (ties are not skipped), plus the documents dated in the last `recheckDays` days (line edits that leave the header's
  marker alone). Tables without a marker are read in full each time, and updated, but only `full` and `reconcile` delete. Nothing changed = no file rewritten,
  state still advances.

### The row hash replaces the API hash

`_row_hash` = sha256 of the document in erp_raw's types (decimals at scale 10 as text, dates ISO, timestamps ISO UTC, NULL as
null, keys sorted, `_*` columns left out) **including its lines** (sorted), so a line-only edit changes it. After a table's
full load every row carries a Firebird hash, so the API sync would see every row as changed. Therefore a table must have **one writer**: once its full load has passed and its numbers match, stop the API sync writing it
(on the machine that runs `engine/erp_sync.py`). Nothing in this folder can enforce that: the repo's one-writer guard
(`firebird_tables` in `engine/customer.py`) is not on master. Until it is, leave the table out of the API sync's modules by hand.

### Keeping erp_core.py in step

`erp_core.py` is copied from `engine/erp_sync.py` (same functions, same file layout). If erp_sync's storage, hash-lookup,
chunk, merge or lock code changes, change `erp_core.py` the same way, or the two writers will disagree about `erp_raw`.
Only `AdlsStorage` differs: it takes its credential from the caller.

### Databricks

Not pushed from the server (no Databricks token there). `databricks_load.py` runs on Databricks on its own schedule; its
receipts skip unchanged files. The `salesorder` / `deliveryorder` / `salesinvoice` publication rule is unchanged: map and
load all three before relying on the pushed numbers.

## What is not here / not verified

* The Run-now worker kit (`agent/worker.py`, `cloud/001_queue.sql` …) is **not in the repo**, so step 7 (job types, schedule
  columns, worker timeout) is not built. Schedule `incremental` with Windows Task Scheduler for now, running as the Windows
  user that ran `protect_reader.py`, with the certificate in `site.json`.
* Nothing here has touched Firebird, Azure, Databricks or the ERP. The SQL runs against SQLite in the tests, with Firebird's
  `FIRST n` rewritten to `LIMIT n`; real Firebird syntax, `fbclient.dll` loading, DPAPI and certificate sign-in are untested.
* The map is derived from the old one-time import's `MAP` (git history, commit `effaf6a^`) and the catalog. 32 of 84 entries
  are `"verify": true` (the old map's "name only" tables). Endpoints with a child table the old map never matched (`*_sdsknockoff`,
  `*_sdsserialnomaster`, `customerdeposit`), the `supplier*` documents, the vouchers and `stockitem` are **not mapped** and stay
  on the API sync: a header is mapped only together with all its line tables, or its lines would be lost on merge.
* `timestampUtcOffsetHours` defaults to 0, which is a guess (taken from the old import) and, unlike `marker_epoch_tz`, is not gated.
* A large text BLOB may reach firebird-driver users as a stream object (see its `stream_blob_threshold`): `Session._rows` reads
  such a value inside the transaction, but this is untested on the real driver. Check a table with long notes before the full load.
* Unknown until the DBA answers: what `LASTMODIFIED` counts, whether an edit to a line or a child row moves the header's marker,
  whether Firebird's timestamps are UTC, and how some values differ from the API's (the old import noted a `DOCAMT` scale).
  Compare a bounded `full` against the API-fed rows before switching a table.
