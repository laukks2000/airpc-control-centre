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
| `{"derive": {"op": "add", "args": [...], "null_if_zero": true}}` | as above; a result of 0 becomes NULL (the API sends NULL for an empty line). add/sub/mul only |
| `{"derive": {"op": "concat", "args": ["geolat", "geolong"], "sep": ", "}}` | text join, numbers as plain digits, CHAR padding removed; any NULL input → NULL. `sep` defaults to "" |
| `{"lookup": {"firebird_table": T, "match": {"T_COL": "erp_col"}, "value": "T_COL"}}` | read in the same snapshot with an IN list per page (never `SY_*`/`REG*`). One match = the value; none or several = NULL, counted in the run's warnings. In the hash |
| `{"const": "false"}` | a constant string on every row, for a column Firebird does not have (it may be absent from `erp_catalog.json`: it joins the file as a STRING like any extra API field). In the hash. Used for `changed` on the lines of salesorder, salesinvoice, deliveryorder, purchaseorder, purchaseinvoice and goodsreceived; the salesorder header keeps `changed` as a `drop` (not written) |
| `{"api": true}` | filled by the API top-up. Not written, not in the hash; Databricks never overwrites it from Firebird rows |
| `{"carry": true}` | not written; Databricks keeps the stored value. Reported as unresolved |

**A Firebird-only column** (e.g. `GEOLAT`, `GEOLONG`, `ROWVER`) is excluded from the output with the table-level
`"drop": ["GEOLAT", ...]` (Firebird names). A derive rule may still read it (`"args": ["geolat", "geolong"]`): it is read, used, never written
and never hashed. `--map-report` does not list a dropped column as an extra.

**Skipping line tables:** `full --tables customer --skip-lines customer_sdsbankacc,customer_sdstariff` loads the header and its other lines and leaves the named
line tables on the API sync: they are not read, not written (an existing file stays as it is), not in the header's row hash, and not part of the verify gate.
Each name must be a line table whose header is in `--tables`; a table named in `--tables` cannot be skipped; `full` only. The run prints
`skipped line tables (stay on the API sync): ...` first and a NOTE per header at the end: its row hash covers only the loaded lines and changes once the
skipped lines are included later.

**CHAR padding:** a table may set `"trim_trailing_spaces": false` (a JSON boolean, default `true`; `--check-map` refuses anything else). `true` strips trailing
spaces only (never tab or newline). `false` writes every string of that table exactly as Firebird returns it, padding and real trailing spaces included.
A line table has its own setting. Set to `false` on `account` and `batch` only.

Any rule may add `"verify": true`: it is listed in `--map-report` but does not block a load (unlike the table-level
`"verify": true`, which does). Seeded, all `verify` (`--check-map` lists each with what it needs): `amountwithtax` → derive `add(amount, taxamt)` in 20 line tables;
`companyitemcode` (18 line tables), `sdsserialnumber` (11), `unitcost` (stockissue lines), `rate`, `sqty` (itemtemplate lines),
`docnosetkey`, `im_scan_autokey` (salesorder) → carry; `geocoordinate` → derive concat(geolat, geolong, ",") in customer/supplier branch;
`changed` → drop. **`localcrwithtax` / `localdrwithtax` (journalentry lines) have NO rule on purpose**: the full load of that table stays blocked
until `verify_rules.py` shows a candidate that matches. **No rule uses `api` yet.**
Note `changed`, `docnosetkey`, `im_scan_autokey` are not in `erp_catalog.json`: they are extra fields the API returned, stored in
Databricks. The audit found 82 mapped tables unchecked: run `--map-report --all`, `api_sample.py`, `resolve_suggest.py`, review.

### What `full` does with carry and api columns

When a table is re-written over an existing file (the first `full` over the API's file re-writes every row, because the row hash differs):
a key already in the file **keeps the stored value** of its carry/api columns (lines are matched by `dtlkey`/`autokey`); a **new key gets NULL**.
Nothing stored (a trial folder) means NULL everywhere. Each run prints it, e.g. `carry/api columns companyitemcode: kept the stored value on
9,990 of 10,000 rows written, NULL on the other 10`. The columns are also listed in `_changes/_columns/<table>.json` for Databricks.

### Checking a rule and a whole table against the API file (offline, read only, you run them)

```
# 1. does a derive rule give what the API file holds? (sample of 20,000 rows per table; every candidate formula; first 5 mismatching keys)
uv run --with pyarrow --with azure-identity --with azure-storage-file-datalake python verify_rules.py --config site.json
uv run --with pyarrow python verify_rules.py --local <folder holding erp_raw/>            # no Azure
#    -> verify_rules.csv (table, column, candidate, compared, matched, mismatched, null_mismatch, rounding_only)
#    geocoordinate needs geolat/geolong, which the API file lacks: make a trial of the branch tables first (step 2, with --keep-dropped), then
uv run --with pyarrow --with azure-identity --with azure-storage-file-datalake python verify_rules.py --config site.json --tables customer_sdsbranch,supplier_sdsbranch --inputs erp_raw_trial

# 2. trial of one table in a scratch folder: set "erpRawPath": "erp_raw_trial" in site.json (only firebird_pilot is refused), then
py firebird_sync.py --config site.json full --tables salesorder
uv run --with pyarrow --with azure-identity --with azure-storage-file-datalake python compare_full.py --config site.json --api erp_raw --trial erp_raw_trial
#    -> compare_salesorder.csv, compare_salesorder_sdsdocdetail.csv and PASS (all explained) / FAIL per table
```

`compare_full.py` joins on `dockey`/`dtlkey` and sorts every difference into a class. The verdict is **PASS (all explained)** (exit code 0)
when UNEXPLAINED is 0, else FAIL (exit code 1):

| class | meaning |
|---|---|
| edited | the header's `updatecount` differs (a line: its header's does): changed in the ERP since the API pull. A table with the LASTMODIFIED marker and no `updatecount` (customer, pricetag, stockgroup, tax) uses `lastmodified` instead, compared as stored |
| new | only in the trial (a line: its header is only in the trial) |
| deleted in source | only in the API file (a line: its header is only in the API file) |
| printed since the API pull | `printcount` is higher in the trial |
| marker-blind change | header row, `updatecount` and `lastmodified` unchanged, in a column listed under `marker_blind_columns` of that table in `firebird_map.json` (seeded: `customerinvoice` paymentamt; `salescreditnote` eiv_*, irbm_*). Counted per column; other columns stay UNEXPLAINED |
| API side decoded (legacy import) | the trial holds base64 and its decoded bytes (utf-8, then cp1252) equal the API text |
| API NULL (legacy import) | `--api-null-ok COL,COL`: these columns are not compared where the API value is NULL |
| UNEXPLAINED | anything else, e.g. a different value with the same `updatecount`, or a line under an unchanged header |

**A table with `"key": null`** (customer_sdsbankacc, customer_sdstariff, supplier_sdsbankacc, supplier_sdstariff, currency_sdscurrencyrate) is no longer
skipped: `compare_full` compares the rows of both sides as multisets. `_synced_at`, `_row_hash` and the columns of a carry/api/drop rule are left out;
each row becomes a tuple and each distinct tuple is counted. It prints the row counts, the rows only in the API and only in the trial, and up to
5 samples of each side (values cut at 80 characters). PASS: identical. REVIEW (exit code 2): the larger one-sided count is under 1% of the larger
row count. FAIL: more. `--api-null-ok COL`: an API row with NULL in that column is matched to a trial row equal in every other column.

**`full --allow-verify`:** tables marked `verify` in the map load too, into a scratch `erpRawPath` only (an `erp_raw` path is refused with
"verify tables load into a scratch folder only; promote after compare_full PASS and after removing the flag"; `full` only). Every verify table
being loaded is printed. Without the flag nothing changes. To promote a table that passed `compare_full`, remove its `verify` flag from the map
(a separate step) and load it normally: `erp_raw` never receives a flagged table.

**Row filter (`"filter"` in the map):** a Firebird table shared by two endpoints (GL_CB for paymentvoucher and receiptvoucher) gives each a
`"filter": {"column": "DOCTYPE", "equals": "<value>"}` (or `"in": [..]`). Every read of that table adds it as a parameterised `AND <column> = ?`
(never string-built SQL). `--check-map` rejects a column that is not a column of the table (an API column, a renamed one or a Firebird-only one
listed in `drop`) and two equal filters. The placeholder value `TODO` is accepted by the loader but refused by `--check-map` (exit code 2), by the
full-load gate and by the source itself, until the real value is set. A line table is read through its parent's keys, so it needs no filter of its own
when its header has one. `fb_discover.py --distinct GL_CB.DOCTYPE` shows the values (see below).

**`"api_only": true`** (a line table entry `{"api_only": true, "kind": "line", "parent": {"table": "<its header>"}}`, no Firebird table): the line table
stays on the API sync, like `--skip-lines` but in the map and always: not read, not written, not part of the header's row hash, its file untouched.
It exists so that the header may load (a header's line tables must all be in the map). Seeded for the `*_sdsknockoff` lines of the mapped
headers and for `assembly_sdsserialnomaster` and `disassembly_sdsserialnomaster`. `compare_full` skips it.

**`parent.header_column`** (a line table): `"parent": {"table": "stockitem", "column": "code", "header_column": "code"}` joins the line's `code` to the
header's `code` instead of to its key, so a stock item (key `dockey`) keeps its own key and its lines are read by the item codes.

**`fb_discover.py`:** read-only, metadata only (RDB$RELATIONS, RDB$RELATION_FIELDS: names, no rows). For each endpoint (and line table) the map
lacks, it scores the Firebird tables by shared column names, prints the top 3, writes `dba_request/discovered.csv` and a `GRANT SELECT ... TO
AIRPC_READ;` block (candidates of 60% or more, then `COMMIT;`). System, `SY_*`, `REG*`, `USERS_RIGHT` and already mapped tables are left out.
`--columns TABLE[,..]` instead prints every column name and type of those tables (metadata only). The T_01_* report caches are never candidates; the top 5 are shown.
`--distinct TABLE.COLUMN[,..]` instead prints the values of those columns and how often each occurs (`GROUP BY`, 50 at most), never from a left-out table.

**A table with no marker** (`"marker": null` in the map; a line table follows its header's) cannot prove an edit. New and deleted still work by key.
Every differing column on joined keys is an *unverifiable edit (no marker)*, never UNEXPLAINED and never PASS by default: per column the count, the
percent of joined rows and up to 5 samples (key, API value, trial value, cut at 80 characters). A column over 5% of the joined rows is flagged
**SYSTEMATIC, likely a rule defect**. The verdict is PASS only with no SYSTEMATIC column and unverifiable rows under 1% of the joined rows; otherwise
**REVIEW** with the reason (exit code 2; 1 stays for a FAIL). `--api-null-ok` works as before. Tables with a marker behave as before.

**Evidence, not a verdict:** for a differing text column whose API value without trailing *spaces* (not tab or newline) equals the trial value,
a line "evidence: trailing-space class" follows the column's line: the row count, the top 3 API `_synced_at` among those rows and over the whole
file, the API rows whose `_synced_at` is not the most common one and whose value ends with a space, and 3 samples. It changes no classification.

It also reports columns only on one side, column order and types (these still FAIL), and the first 3 keys of each UNEXPLAINED finding (a line
shows its header key too). Line tables are explained by their header files, which are read even if only the line table is named. Columns with
a carry/api/drop rule are not compared: they are listed with how many are NULL in the trial. A `_synced_at` that is `timestamp[ns]` in the API
file and `timestamp[us, tz=UTC]` in the trial is a note.

Two diagnostics help choose a rule. For every column only the API file has, it prints the NULL count and the 5 most frequent values. For a derive
column (add/sub/mul) named in `--api-null-ok` it looks at the documents where the API filled at least one value and counts the lines whose result
is 0, split by API value (NULL or 0) and trial value, then prints `suggested null_if_zero: true/false` (`null_if_zero` is each table's own setting
on its `amountwithtax` rule). `full --keep-dropped` (trial folders only; erpRawPath must contain "trial") also writes the dropped Firebird-only
columns so `verify_rules.py --inputs` can read them; such a folder fails `compare_full` on purpose. To adopt a rule: paste the JSON
`verify_rules.py` prints, then remove `"verify"`.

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
uv run python firebird-sync/tests/test_resolve_tools.py     # drop/concat, gate, carry kept by full, verify_rules.py, compare_full.py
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
