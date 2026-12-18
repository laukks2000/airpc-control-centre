# firebird-sync

Firebird → `erp_raw` (Parquet on Azure Data Lake), run on Ninamaju's Windows server. **One full historical load, then
append-only**: every 5 minutes the server writes the few rows that changed as small files, and Databricks applies them.
Firebird is only **read**. Everything is in this folder (it imports nothing from `engine/`), so it can be copied to the
server on its own.

```
full         once: the base files erp_raw/<table>.parquet (as erp_sync.py writes them) + the state/cutoff per table
incremental  every 5 min: rows changed since the cutoff -> ONE file per table in erp_raw/_changes/ + ONE manifest per run.
             Never reads or rewrites a base file
reconcile    01:00: read every row, compare with base + committed changes, write differences and deletes the same way
compact      03:00: fold the changes Databricks has already applied into the base files; drop old change files
```

## What goes on the server

The whole folder (`tests/` optional). Python 3.12 (64-bit) and the 64-bit Firebird client (`fbclient.dll`, Firebird 3/4/5 in
`Program Files\Firebird`):

```
pip install pyarrow azure-identity azure-storage-file-datalake firebird-driver==2.1.2
pip install requests keyring        # only if apiTopUp is turned on (below)
```

No ERP key, Databricks token or `engine/` file is needed — unless `apiTopUp` is on, which needs the ERP key (see *API top-up*).

## Settings: `site.json`

Copy `site.example.json` to `site.json` (git-ignored; host, database path and a login **name**, no secret).

| Key | Meaning |
|---|---|
| `allowLiveRead` | master switch. Anything that connects to Firebird refuses unless it is `true` (`compact` reads only Azure) |
| `firebirdHost`, `firebirdPort`, `firebirdDatabase` | the server and the exact database path (the server must report the same path) |
| `readerUser` | the DBA's dedicated non-admin reader (SYSDBA, ADMIN, PUBLIC are refused) |
| `readerSecretPath` | file made by `protect_reader.py` (Windows DPAPI: only this Windows user on this computer can read it) |
| `storageAccount`, `storageContainer` | `ninamaju` / `erp` |
| `storageTenantId`, `storageClientId`, `storageCertificatePath` | all three: certificate sign-in (the server). None: `az login` (a developer machine) |
| `erpRawPath` | `erp_raw`. Never `firebird_pilot` |
| `mapPath` | `firebird_map.json` |
| `marker_epoch_tz` | what `LASTMODIFIED` counts: `epoch` (UTC time of value 0), `unit` (`s`/`ms`), `utcOffsetHours`. **No default: a run refuses without it** |
| `timestampUtcOffsetHours` | shift applied to Firebird timestamps to get UTC. Default 0 is a guess: verify |
| `overlapSeconds` (600), `pageSize` (5000), `deleteGuardPct` (90) | window overlap, rows per page, delete guard (reconcile only) |
| `recheckDays` (1) | also re-read documents dated in the last N days (a line edited without touching the header's marker). Only rows whose hash differs from the last one written are written |
| `changeRetentionDays` (7) | `compact` deletes folded change files (and orphans) older than this |
| `slowRunSeconds` (240) | a run longer than this prints a warning: it may not fit its interval |
| `apiTopUp` (false), `apiMaxCallsPerRun` (30), `apiMaxCallsPerDay` (1500), `pauseSeconds` (2) | the API top-up and its caps |
| `erpKeychainService`, `erpApiHost`, `erpApiRegion`, `erpApiService` | only for the top-up (and `api_sample.py`): the key store entry holding `access_key` and `secret_key`, and the API's host, region and SigV4 service name |

## Commands

```
py protect_reader.py C:\ProgramData\AirpcSync\reader.secret          # once; hidden prompt, never an argument
py firebird_sync.py --check-map                                      # offline: map and resolve rules valid?
py firebird_sync.py --config site.json --map-report                  # live, read-only: column differences per table
py firebird_sync.py --config site.json --map-report --all            # every mapped table, also -> map-report.csv
py firebird_sync.py --config site.json full --tables salesorder      # the historical load (then ALL)
py firebird_sync.py --config site.json incremental                   # every 5 min
py firebird_sync.py --config site.json reconcile                     # 01:00
py firebird_sync.py --config site.json compact                       # 03:00
py api_sample.py --host ... --region ... --service-name ... --service <keychain>   # developer Mac only: ERP field names -> api-fields.csv
py resolve_suggest.py --report map-report.csv --api api-fields.csv                 # -> resolve.suggested.json (never edits the map)
```

Exit code 0 = every table fine, 1 = a table failed or stopped, 2 = the full load was refused. A table whose lock is held is
skipped. `full` does not start while a selected table is marked `"verify": true`, has a PROBLEM, or has an erp_raw column that
Firebird lacks and no rule covers (see *Columns Firebird does not have*); `--accept-missing <table>` overrides loudly.

## What incremental writes

Per table with changes, per run (`<run_id>` = `20261218T064229-294aa8`: UTC time + random):

```
erp_raw/_changes/<header_table>/<run_id>.parquet   the changed headers: written columns + _row_hash, _synced_at, _run_id, _op
erp_raw/_changes/<line_table>/<run_id>.parquet     all lines of those headers: + _parent_key, _synced_at, _run_id, _op
erp_raw/_changes/_manifests/<seq>-<run_id>.json    ONE per run, for all its tables
erp_raw/_state/<table>.json                        cutoff, recent hashes, last_full, compacted_through
```

* `_op` is `upsert` or `delete` (deletes come only from reconcile). A header file holds one row per key; the lines of a header are
  exactly the line rows with its `_parent_key` and `_run_id`. An empty result writes no file.
* A manifest: `{version, name, seq, run_id, prior, at, mode, map_version, host, files: [{table, path, kind, rows, bytes, sha256,
  endpoint, key, cutoff:{lo,hi}, children}]}`. `kind` is `header`, `line`, `api_header` or `api_line`; `prior` is the manifest before it.
* **Order: data files, manifest, cutoffs.** A file is created only if absent and never rewritten. A crash before the manifest leaves
  orphan files that nothing applies (`compact` sweeps old ones). Sequence numbers are handed out under a short lock
  (`_manifests/COMMIT`, stale after 10 min), so two runs (incremental and the 01:00 reconcile) cannot both take number N.
  A table that fails is left out of the manifest and keeps its cutoff; its window is read again next run.
* **No stored hashes and no `merge()` on the 5-minute path.** The overlap window re-reads ~10 minutes of rows each run; `state.recent`
  keeps the last hash written for those rows (and for the re-check window's), so a row is written again only if it changed.
* Tables without a `LASTMODIFIED` marker are not read every 5 minutes: the nightly reconcile covers them.
* The row hash covers the header's written columns, derived and looked-up values, and all its lines (sorted). It replaces the API hash.

## Columns Firebird does not have: `resolve` in `firebird_map.json`

Per table, `"resolve": {"<erp_raw column>": rule}`; exactly one rule per column:

| Rule | Effect |
|---|---|
| `{"drop": true}` | not written |
| `{"derive": {"op": "add"\|"sub"\|"mul"\|"coalesce", "args": ["col", 2, ...]}}` | computed from the row's typed values (Decimal; NULL in → NULL out; no eval). In the hash |
| `{"lookup": {"firebird_table": T, "match": {"T_COL": "erp_col"}, "value": "T_COL"}}` | read in the same snapshot with an IN list per page (never `SY_*`/`REG*`). One match = the value; none or several = NULL, counted in the run's warnings. In the hash |
| `{"api": true}` | filled by the API top-up. Not written, not in the hash; Databricks never overwrites it from Firebird rows |
| `{"carry": true}` | not written; Databricks keeps the stored value. Reported as unresolved |

Any rule may add `"verify": true`: it is listed in `--map-report` but does not block a load (unlike the table-level
`"verify": true`, which does). Seeded for `salesorder`: `changed` → drop (header and lines); `amountwithtax` → derive
`add(amount, taxamt)` (lines); `companyitemcode` (lines), `docnosetkey`, `im_scan_autokey` → carry, verify. **No rule uses `api` yet.**
Note `changed`, `docnosetkey`, `im_scan_autokey` are not in `erp_catalog.json`: they are extra fields the API returned, stored in
Databricks. The audit found 82 mapped tables unchecked: run `--map-report --all`, `api_sample.py`, `resolve_suggest.py`, review.

## Databricks: `apply_changes` (engine/databricks_load.py)

Once appends are switched on, a Databricks job (no token on the server) runs `apply_changes(spark)` every 5–15 minutes; each run costs cluster time, so a longer
interval means fewer, bigger applies (up to 50 manifests per run, all checked first). It: takes an `APPLYING` lock; reads
`_applied.json`; checks the `prior` chain and each file's size, sha256 and row count (any mismatch stops there: nothing from
that manifest is applied); then per endpoint, lines first and header last:

```sql
MERGE INTO <catalog>.<schema>.salesorder t USING erp_chg_h s ON t.dockey = s.dockey   -- s = latest version per key
  WHEN MATCHED AND s._op = 'delete' AND (s._synced_at > t._synced_at OR t._synced_at IS NULL) THEN DELETE
  WHEN MATCHED AND s._op = 'upsert' AND (s._synced_at > t._synced_at OR t._synced_at IS NULL) AND NOT (s._row_hash <=> t._row_hash)
       THEN UPDATE SET t.docno = s.docno, ..., t._row_hash = s._row_hash, t._synced_at = s._synced_at
  WHEN NOT MATCHED AND s._op = 'upsert' THEN INSERT (dockey, docno, ..., _row_hash, _synced_at) VALUES (s.dockey, ...)
-- api files:  MERGE ... ON t.key = s.key WHEN MATCHED THEN UPDATE SET t.<api column> = s.<api column>
```

Only columns the file carries are named, so api/carry columns keep their value. **Lines**: for the parents that apply, the line set is
replaced (`writeTo(...).overwrite(_parent_key IN (...))`, i.e. REPLACE WHERE), with the carry/api columns copied from the old lines by
`dtlkey`/`autokey`; deleted parents get an empty replacement. `salesorder`, `deliveryorder`, `salesinvoice` are applied last, together.
Then `_applied.json` = `{last, at, tables}` is written. Once a table is in `tables`, the existing full-file merge skips it (its base file
is older than the changes; `--force` loads it anyway). The base-file merge also stops overwriting `keep` columns
(`_changes/_columns/<table>.json`, written by `full` and `compact`).

## API top-up (off by default)

Only for columns with an `{"api": true}` rule. After an incremental run, for the keys of its upserted headers: one
`GET /<endpoint>/<key>` each, one worker, `pauseSeconds` apart, ≤ `apiMaxCallsPerRun` per run and `apiMaxCallsPerDay` per UTC day
(`_state/_api_budget.json`); keys the budget does not reach wait in `erp_raw/_retry/<endpoint>.apitopup.json`, oldest first. An
`ErpConnectionLimit` or out-of-memory answer stops the top-up until the next UTC day; the Firebird path is unaffected. The result is
`_changes/<table>/<run_id>.api.parquet` (the key and the api columns), listed in a manifest of its own. History is not topped up:
the first run only sets its cursor at the newest manifest. **Turning it on puts the ERP access key on this server** (Windows
credential store: `keyring.set_password(service, "access_key", ...)`), which this folder otherwise never needs. Each request carries
an `X-Request-Source: firebird-sync` header (not part of the signature).

## Scheduling: not yet

While the bulk load is being tested, **nothing is scheduled**: run `full` by hand, and do not create Task Scheduler jobs for
`incremental`, `reconcile` or `compact`, or a Databricks job for `apply_changes`. The code is here and tested offline; the schedule
(incremental every 5 minutes, reconcile 01:00, compact 03:00, `apply_changes` every 5–15 minutes, all "Do not start a new instance",
as the Windows user that ran `protect_reader.py`) is switched on later, when asked.

One writer per table: once a table's full load matches, take it out of the ERP-API sync (`engine/erp_sync.py`) by hand: nothing
here can enforce it.

## Keeping erp_core.py in step

`erp_core.py` is copied from `engine/erp_sync.py` (storage, hash lookup, chunks, merge, locks); `erp_api.py` from its `ErpClient`.
If those change there, change them here too, or the base files will disagree. Only `AdlsStorage` differs (it takes its credential).

## Tests (offline: a fake Firebird on SQLite, a local folder for Azure, a fake ERP client)

```
uv run python firebird-sync/tests/test_firebird_sync.py     # server side
uv run python firebird-sync/tests/test_api.py               # API top-up, discovery scripts
uv run python firebird-sync/tests/test_apply_changes.py     # Databricks side: manifests as the server writes them (imports engine/databricks_load.py)
```

## Not verified

* Nothing here has touched Firebird, Azure, Databricks or the ERP. The SQL runs on SQLite (`FIRST n` → `LIMIT n`); real Firebird
  syntax, `fbclient.dll` loading, DPAPI, certificate sign-in, and `keyring` on Windows are untested.
* **The Spark code in `apply_changes` has never run** (no pyspark here): the MERGE/REPLACE WHERE text, the line carry join and the
  binaryFile/dbutils store are covered only by their pure parts. Try it on a copy of one table first.
* The reconcile and a first re-check run hold their changed rows in memory (one file per table per run): fine for dozens or
  thousands of rows, not for a table that differs entirely.
* The Run-now worker kit is not in the repo, so no job types or schedule columns were built.
* 32 of 84 map entries are `"verify": true`; 19 endpoints are unmapped and stay on the API sync.
