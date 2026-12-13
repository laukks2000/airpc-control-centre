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
| `customers/<name>/` | `customer.json`: everything specific to one customer. No secrets |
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

Run these from the repository root. `--customer` defaults to `ninamaju`.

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

**Records without a `_row_hash`** (rows from the Firebird import) are not fetched by a normal run. To fill them in,
run off-peak with `--backfill-null-hash 1000`: at most 1,000 per table, oldest key first. The ERP has run out of memory
after about 2,700 requests, so one batch of 1,000 per night is suggested.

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

salesorder, deliveryorder and salesinvoice, with their line tables, are pushed only when all three succeed in the same
run. A run with only one of them saves to Azure and does not push it; use step 2 to load it by hand.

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
(`erp_raw/_staging/<table>/RUNNING`) and removes it when it ends. Another sync or push of the same table waits (and says
who holds it). Other tables are not affected, so two computers can work on different tables at once. A sync renews its
lock after every saved chunk; a lock not renewed for 24 hours is treated as dead. **Stop** in the web form also removes
any lock its job left behind (saved chunks stay). If a run was ended any other way (terminal closed, Mac shut down),
delete its `RUNNING` file in Azure.
