"""Where verify_rules.py and compare_full.py read Parquet from. Read only: nothing here writes, lists or deletes.

  --local DIR     a folder laid out like the container (erp_raw/<table>.parquet): no Azure, no login
  --config FILE   site.json: storageAccount/storageContainer, read with the same credential as the sync
                  (a certificate if site.json has one, else `az login`)
"""

import json
import os
import sys

import erp_core as ec

HERE = os.path.dirname(os.path.abspath(__file__))


def add_args(p):
    p.add_argument("--config", default=os.path.join(HERE, "site.json"), help="site.json (default: next to this file)")
    p.add_argument("--local", metavar="DIR", help="read a local folder instead of Azure")
    p.add_argument("--map", default=os.path.join(HERE, "firebird_map.json"), help="firebird_map.json (keys and rules)")


def open_storage(a):
    if a.local:
        return ec.LocalStorage(a.local)
    from firebird_sync import make_storage

    with open(a.config) as f:
        return make_storage(json.load(f))


def read_table(storage, folder, name, columns=None):
    """erp_raw/<name>.parquet as an Arrow table, or None when the file is not there."""
    path = f"{folder.strip('/')}/{name}.parquet"
    return ec.read_parquet(storage, path, columns=columns) if storage.exists(path) else None


def command_line():
    """The command as it was run, for the head of a report."""
    return "uv run --with pyarrow --with azure-identity --with azure-storage-file-datalake python " + " ".join(
        os.path.basename(x) if i == 0 else x for i, x in enumerate(sys.argv))
