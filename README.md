# airpc-control-center

One repository for the AirPC sync engine, the customer control center web app and the per-customer config.
The engine moves SQL Account ERP data into Azure Data Lake as Parquet, then into Databricks. The only customer today
is Ninamaju. See [docs/architecture.md](docs/architecture.md) for what exists and what is planned.

## Folders

| Folder | What is in it |
|---|---|
| `engine/` | The sync engine, the same code for every customer, and its local web form (`app.py`) |
| `engine/tests/` | Offline tests |
| `control-center/` | The hosted multi-customer web portal (airpc.my). Not connected to the engine yet. See its [README](control-center/README.md) |
| `docs/` | Design notes |

`archive/` (old files) is on this Mac only: git ignores it.

## Setup

```bash
uv sync --extra databricks   # plain `uv sync` leaves databricks-connect out (and removes it if installed)
az login                     # Azure Storage access
```

- ERP keys in the macOS Keychain: service `sqlaccount-api` (names `access_key` and `secret_key`).
- Databricks token in the Keychain: service `databricks`, name `token`. How to store it is at the top of
  `engine/databricks_load.py`.

## Run

Run these from the repository root. `--customer` defaults to `ninamaju`; each customer's storage, ERP API and
Databricks values are in `engine/customer.py` (no secrets).

### 1. ERP to Azure (`erp_sync.py`)

The mode is not a command line option. Set `"mode"` in `SETTINGS` at the top of `engine/erp_sync.py`, then run:

```bash
uv run python engine/erp_sync.py --customer ninamaju
```

| `"mode"` | What the command does |
|---|---|
| `"check"` | Tests ERP and Azure access. Writes only a tiny test file, then removes it |
| `"sync"` | Copies data. This is what the file is set to now |

Check `modules`, `date_from`, `date_to` and `push_databricks` in the same block before a sync. With `push_databricks`
on (the default) it runs step 2 for the synced tables as soon as the files are saved. For a long run, put
`caffeinate -i` in front so the Mac stays awake.

**Records without a `_row_hash`** (rows from the Firebird import) are not fetched by a normal run. See
[Off-peak backfill](#off-peak-backfill).

### 2. Azure to Databricks (`databricks_load.py`)

Merges the `erp_raw` files into the Delta tables. It inserts new rows, updates newer ones, and deletes rows that left
the file (only if the file still has 90% of the table).

```bash
uv run --extra databricks python engine/databricks_load.py --customer ninamaju
```

### Hourly run

Settings for the `hourly` block. There is no profile switch: put these values into `SETTINGS` in `engine/erp_sync.py`
(the other settings stay as they are). Nothing in this repository schedules the run.

```python
# hourly
"mode": "sync",
"modules": "ALL",           # every supported table
"date_from": "yesterday",   # documents dated yesterday and today (Malaysia time); master tables are always listed in full
"date_to": "today",
"recheck_days": 1,          # re-fetch lines of yesterday's and today's documents: one ERP call for each
"backfill_null_hash": 0,    # never fetch Firebird rows in the hourly run
"push_databricks": True,
```

The command, once those values are in place:

```bash
caffeinate -i uv run --extra databricks python engine/erp_sync.py --customer ninamaju
```

salesorder, deliveryorder and salesinvoice, with their line tables, are pushed only when all three succeed in the same
run. A run with only one of them saves to Azure and does not push it; use step 2 to load it by hand.

A push skips a table whose file has not changed since its last successful push (receipt in
`erp_raw/_receipts/<table>.json`, valid 24 h). `databricks_load.py --force` loads it anyway.

### Off-peak backfill

```bash
caffeinate -i uv run --extra databricks python engine/erp_sync.py --customer ninamaju --backfill-null-hash 1000
```

It fetches the detail of records stored without a `_row_hash` and writes the real hash, oldest key first.

- The number is **per table**. The ERP has run out of memory after about 2,700 requests, so suggest one batch of 1,000
  a night: set `modules` to one table (start with `customer`) rather than `ALL`.
- It only reaches records the run lists. Master tables are listed in full; documents only between `date_from` and
  `date_to`, so widen the period to backfill older documents.
- Do not run it while the hourly run is going: each table takes one writer, and the second run fails that table.

### Reading a table's summary

```
customer: absent 3, null hash 7,220 (0 backfilled), different hash 2, matching 12, forced re-check 0 -> 5 to fetch, 0 deleted
```

| Count | Meaning | Fetched? |
|---|---|---|
| absent | The ERP lists it, Azure does not have it: new, or never saved | Yes |
| null hash | Azure has it without a `_row_hash` (Firebird import) | Only by a backfill run, or `full_refresh` |
| different hash | The header changed since it was saved | Yes |
| matching | The header is unchanged | No, unless forced |
| forced re-check | Matching records fetched anyway (`recheck_days` or `full_refresh`) | Yes |

"to fetch" also includes records that failed earlier and records the list skipped but the ERP still has.

### A FAILED table

- `FAILED: <table>: N records could not be fetched`: the good records are saved and merged in Azure, but the table is
  **not pushed** to Databricks and the run exits with an error. The `WARNING` line above it groups the causes (an HTTP
  status, `empty or missing detail response`, `the detail answered with a different record`). The failed keys are in
  `erp_raw/_retry/<table>.json`; the next run tries them first and removes each once it is saved. A key that fails every
  time keeps its table FAILED, and out of Databricks, until the cause is fixed. Removing it from that file does not help
  while the list still shows the record as new or changed: it is queued again.
- `FAILED: <ErrorName>: ...`: the table stopped early. The message says why, for example a lock held by another run,
  every fetch failing, or a number too large for `DECIMAL(38,10)`.
- `STOPPED: ...`: the ERP is full. The run ends there and later tables are not started.
- `(HTTP 401 on /<table>: the key has space=..)`: the sign-in was refused; the flags say whether the key has characters
  that could affect signing.

### Web form

```bash
uv run python engine/app.py   # then open http://127.0.0.1:8765
```

It runs steps 1 and 2 with a form instead of editing `SETTINGS`, always for the default customer. It listens on this
Mac only and has no login. The language picker (top right) switches between English, Bahasa Melayu and 中文; the job log
lines stay in English.

Under Advanced, **Tasks** is how many tables are pulled at the same time and **Workers per task** is how many ERP
connections each of them uses (tasks × workers is at most 10). With more than one task, each table runs as its own
`erp_sync` process, the next table starts when one finishes, and Databricks is pushed once at the end. Stop, or an ERP
that reports it is full, ends every task and skips that push. Each task holds its table in memory.

## Tests (no network needed)

```bash
uv run python engine/tests/test_local.py
uv run python engine/app.py selftest
(cd control-center && node --test tests/workspace.test.cjs)   # Node 20+; more in control-center/README.md
```

## Locks

While a job writes or loads a table it keeps a `RUNNING` file for that table only
(`erp_raw/_staging/<table>/RUNNING`) and removes it when it ends. The file is created in one step, so of two runs
starting together only one gets it, and only the run that wrote it renews or removes it. A notebook's `load(spark)` takes
the same locks (not tried on Databricks yet). Another sync or push of the same table waits (and says
who holds it). Other tables are not affected, so two computers can work on different tables at once. A sync renews its
lock after every saved chunk; a lock not renewed for 24 hours is treated as dead. **Stop** in the web form also removes
any lock its job left behind (saved chunks stay). If a run was ended any other way (terminal closed, Mac shut down),
delete its `RUNNING` file in Azure.
