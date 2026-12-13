"""Per-customer values. No secrets here, ever. Standard library only: databricks_load.py also runs on Databricks."""

import sys

DEFAULT = "ninamaju"
SYNC_KEYS = ("storage_account", "container", "base_path", "keychain_service", "api_host", "api_region", "api_service")
CUSTOMERS = {
    "ninamaju": {
        "storage_account": "ninamaju",  # Azure Data Lake Storage Gen2: where the Parquet files go
        "container": "erp",
        "base_path": "erp_raw",
        "keychain_service": "sqlaccount-api",  # name of the macOS Keychain entry with the ERP keys, not the keys
        "api_host": "https://api.sql.my",  # SQL Account API
        "api_region": "ap-southeast-5",
        "api_service": "sqlaccount",
        "databricks": {  # where the Delta tables live
            "catalog": "dbw_ninamaju_dev",
            "schema": "erp_raw",
            "host": "adb-7405607200337928.8.azuredatabricks.net",
        },
    },
}


def load(name=DEFAULT):
    if name not in CUSTOMERS:
        sys.exit(f"No config for customer '{name}'.")
    return CUSTOMERS[name]


def sync_settings(name=DEFAULT):
    """The values erp_sync.py takes into its SETTINGS."""
    c = load(name)
    return {k: c[k] for k in SYNC_KEYS}


def databricks_settings(name=DEFAULT):
    """The values databricks_load.py takes into its SETTINGS."""
    c = load(name)
    return {"source": f"abfss://{c['container']}@{c['storage_account']}.dfs.core.windows.net/{c['base_path']}", **c["databricks"]}
