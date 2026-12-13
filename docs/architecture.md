# Architecture

One control center, one sync engine, many customers. Today there are two halves that are **not connected**: the sync
engine runs by hand on one Mac, and the control center portal saves settings that nothing reads yet.

"Today" below means it is in this repository. It does not say what is currently deployed.

| Part | Today | Planned (not built) |
|---|---|---|
| Sign-in | Portal: username and password, one operator plus per-customer staff accounts, sessions in Azure SQL. Engine: `az login` | One Entra ID sign-in |
| Customer list | Portal: a registry in Azure SQL (schema `airpc_workspace`). Engine: `customers/<name>/customer.json` | One registry for both |
| Web app | `control-center/`: static site on Netlify, .NET 10 API on an Azure Web App, Azure SQL. `engine/app.py`: local form, one customer | The portal starts and stops runs |
| Storage | Ninamaju: storage account `ninamaju`, container `erp` | A separate storage container per customer |
| Databricks | Ninamaju: catalog `dbw_ninamaju_dev`, schema `erp_raw` | A separate catalog per customer |
| ERP keys | macOS Keychain. The portal stores only the Keychain service name | Azure Key Vault |
| Running the engine | By hand on the Mac. The portal's Run and Stop answer "runner is not connected" | A scheduled cloud job, or a worker the portal drives (see below) |

## Data flow (today)

```
SQL Account ERP --(HTTP GET only)--> erp_sync.py --> Parquet on ADLS Gen2 (erp_raw/) --> databricks_load.py --> Delta tables

Browser --> Netlify (airpc.my) --/api/*--> Azure Web App --> Azure SQL        (no link to the engine above)
```

The Parquet files are the source of truth for the Databricks tables.

## To solve before the planned parts work

- **Where the runner lives.** This document said "a scheduled cloud job". `control-center/README.md` hands off to a
  worker on the Ninamaju Windows machine. Pick one.
- **Two places for customer settings.** The portal saves ERP settings per pipeline in SQL (`ErpSetup`). The engine reads
  `customer.json` and the `SETTINGS` blocks. A runner has to read the portal's copy, or the two will drift.
- **Different limits.** The portal accepts up to 26 ERP connections and has no "push to Databricks" setting. The local
  form caps at 10.
- **Locks.** A table lock is created atomically and owned by one run, but this is not yet tried against Azure or a
  notebook. Test two simultaneous starts before scheduling (see [TESTING.md](../TESTING.md)).
- **Sign-in in the cloud.** The engine signs in to Azure with your `az login` and reads keys from the Keychain. A cloud
  job needs a managed identity and Key Vault instead.
- **Databricks token.** There is one Keychain entry (`databricks` / `token`), not one per customer.
