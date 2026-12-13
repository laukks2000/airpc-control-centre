"""erp_raw/*.parquet on ADLS -> MERGE into the existing Delta tables in Databricks (insert missing rows, update newer ones).

The tables in <catalog>.<schema> are shared with other notebooks, so this never drops a table and never changes its
schema. Per table, matching rows by key:
  * row not in the table          -> inserted
  * row in both, file row NEWER   -> updated (file _synced_at > table _synced_at). Rows with a NULL _row_hash (they
                                     came from the one-time Firebird import) never overwrite an existing row.
  * row in both, otherwise        -> left alone, so a re-run changes nothing and creates no duplicates
  * row in the table, not in file -> deleted (erp_sync.py removed it), but only when the file still holds at least
                                     GUARD of the table's rows. A short or damaged file deletes nothing.
Keys: the catalog key for header tables; dtlkey or autokey for line tables. A line table with neither (serial numbers,
knock-offs, currency rates) is replaced as a whole, or per parent when the guard stops the deletes.
Locks: the same per-table RUNNING file erp_sync.py uses (<source>/_staging/<table>/RUNNING). A push locks only the
tables it loads and unlocks them when it ends, so two computers can push different tables at the same time, while a
sync and a push of one table (or two pushes of it) wait for each other. A lock older than 24 h is treated as dead.
Columns the table does not have (e.g. `changed`) are ignored. Undo: DESCRIBE HISTORY <table>, then RESTORE TABLE.
Only the top-level erp_raw/*.parquet files are read: _backup/, _staging/ and firebird/ are skipped. With `only` empty,
only files named in erp_catalog.json are loaded; unexpected and missing ones are listed.
After a table is merged a receipt is written to <source>/_receipts/<table>.json; the same file is then skipped for 24 h
(--force loads it anyway).

Run it on Databricks compute (the SQL warehouse cannot run PySpark):
  * notebook or job: upload this file, erp_sync.py, customer.py, erp_catalog.json and the customer's customer.json
    together, then call load(spark)
  * from your Mac with Databricks Connect (serverless):
    `uv run --extra databricks python engine/databricks_load.py --customer ninamaju`. The token is read from the
    macOS Keychain (service "databricks", name "token"), like the ERP keys in erp_sync.py. Store it once, typing it
    at the prompt (no quotes, nothing lands in shell history):
        uv run python -c "import keyring, getpass; keyring.set_password('databricks', 'token', getpass.getpass())"
    Never put the token in this file.
Do not run it while erp_sync.py is writing the same files.
"""

import argparse
import datetime as dt
import json
import os
import re
import sys
import time

import customer

SETTINGS = {
    "only": "",  # "" = every table, or e.g. "customer,currency" to try a few first
    "force": False,  # True (--force) = also load files that match their receipt
    # source (abfss folder), catalog, schema and host (workspace host, not a secret) come from customers/<name>/customer.json
    **customer.databricks_settings(),
}


GUARD = 0.9  # shortcut: one fixed share for every table; make it a setting if a table legitimately shrinks more
RECEIPT_MAX_HOURS = 24  # an unchanged file is merged again after this, so a direct edit in Delta is looked at


def should_prune(n_src, n_tgt):
    """May rows missing from the file be deleted from the table? Only if the file still looks complete."""
    return n_tgt == 0 or n_src >= n_tgt * GUARD


def merge_one(spark, tgt, path, header_key):
    """MERGE one erp_raw file into its Delta table `tgt`. Returns a short text for the report."""
    df = spark.read.parquet(path)
    tgt_cols = spark.table(tgt).columns
    if "_row_hash" in tgt_cols and "_row_hash" not in df.columns:  # could not tell Firebird rows from API rows
        raise RuntimeError("the table has _row_hash but the file does not: nothing was changed")
    src = df.select(*[c for c in tgt_cols if c in df.columns])  # the table's own columns only
    src.createOrReplaceTempView("erp_src")
    n_src, n_tgt = src.count(), spark.table(tgt).count()
    prune = should_prune(n_src, n_tgt)  # the file looks complete: rows missing from it are really gone
    note = "" if prune else f"; deletes skipped, file has {n_src:,} of {n_tgt:,} rows"
    key = header_key or next((k for k in ("dtlkey", "autokey") if k in src.columns), None)
    if key is None:  # line table without a row id
        if prune:  # the file is the whole table: one atomic replace also drops lines of removed parents
            from pyspark.sql import functions as F

            src.writeTo(tgt).overwrite(F.lit(True))
            return "table replaced"
        from pyspark.sql import functions as F

        # one atomic replace (REPLACE WHERE). The parents are listed as values: Delta documents IN with literals only
        # shortcut: collects the parent keys to this process; join instead if a short file ever holds millions
        parents = [r[0] for r in src.select("_parent_key").distinct().collect()]
        if parents:
            src.writeTo(tgt).overwrite(F.col("_parent_key").isin(parents))
        return "lines replaced per parent" + note
    newer = "(s._synced_at > t._synced_at OR t._synced_at IS NULL)"
    if "_row_hash" in tgt_cols:
        newer += " AND s._row_hash IS NOT NULL"
    r = spark.sql(f"MERGE INTO {tgt} t USING erp_src s ON t.{key} = s.{key} "
                  f"WHEN MATCHED AND {newer} THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
                  + (" WHEN NOT MATCHED BY SOURCE THEN DELETE" if prune else "")).collect()[0]
    return f"updated {r['num_updated_rows']:,}, inserted {r['num_inserted_rows']:,}, deleted {r['num_deleted_rows']:,}" + note


LOCK_MAX_HOURS = 24  # same as erp_sync.LOCK_MAX_AGE: an older lock belongs to a run that crashed


def fresh_locks(items, want, now=None):
    """Lock paths from (path, file bytes) pairs that block loading `want` (empty = all tables): not dead, and on one of the tables."""
    now, out = now or dt.datetime.now(dt.UTC), []
    for path, content in items:
        endpoint = path.rsplit("/", 2)[1]  # .../_staging/<endpoint>/RUNNING; endpoint = the ERP table the lock is for
        try:
            if now - dt.datetime.fromisoformat(json.loads(bytes(content))["since"]) > dt.timedelta(hours=LOCK_MAX_HOURS):
                continue
        except (ValueError, KeyError, TypeError):
            pass  # unreadable lock: assume it is alive
        if not want or any(t == endpoint or t.startswith(endpoint + "_") for t in want):
            out.append(path)
    return sorted(out)


def running_now(spark, source, want=()):
    """Paths of the live RUNNING locks that erp_sync.py or another push hold on the tables in `want`."""
    from pyspark.errors import AnalysisException

    try:
        rows = spark.read.format("binaryFile").load(source + "/_staging/*/RUNNING").select("path", "content").collect()
    except AnalysisException as e:  # nothing matches: no _staging folder, or no run in progress
        if "PATH_NOT_FOUND" not in str(e) and "Path does not exist" not in str(e):
            raise  # cannot tell whether someone is writing: fail closed
        return []
    return fresh_locks([(r.path, r.content) for r in rows], want)


class NotebookStorage:
    """The file calls the locks need, through dbutils: a notebook signs in with your Databricks identity, not `az login`."""

    # shortcut: never run on Databricks compute; try it on a test folder before relying on it. A stale lock cannot
    # be replaced only-if-unchanged here, so it has to be deleted by hand
    def __init__(self, spark, root):
        from pyspark.dbutils import DBUtils

        self.fs, self.root = DBUtils(spark).fs, root

    def _p(self, path):
        return f"{self.root}/{path}"

    def create(self, path, data):
        try:
            self.fs.put(self._p(path), data.decode(), False)  # fails if the file exists
        except Exception as e:
            if "FileAlreadyExists" not in str(e):
                raise
            return False
        return True

    def exists(self, path):
        try:
            self.fs.ls(self._p(path))
        except Exception as e:
            if "FileNotFoundException" not in str(e):
                raise  # cannot tell: fail closed
            return False
        return True

    def read(self, path):
        return self.fs.head(self._p(path)).encode()

    def read_etag(self, path):
        return self.read(path), None

    def replace(self, path, data, etag):
        return False

    def write(self, path, data):
        self.fs.put(self._p(path), data.decode(), True)

    def delete(self, path):
        self.fs.rm(self._p(path))


def load(spark, cfg=SETTINGS, storage=None):
    """Merge the files into the tables. A notebook calls load(spark), which takes the same per-table locks as main();
    main() passes its `storage` after locking the tables itself."""
    if storage is not None:
        return merge_files(spark, cfg, storage)
    import erp_sync as es  # upload erp_sync.py next to this file

    want = {t.strip() for t in cfg["only"].split(",") if t.strip()}
    busy = running_now(spark, cfg["source"], want)
    if busy:
        raise RuntimeError(f"These tables are locked by a sync or another push: {busy}. Wait for it, or delete the RUNNING file if it crashed.")
    es_cfg, endpoints = lock_targets(cfg, es.load_catalog())
    storage = NotebookStorage(spark, f"abfss://{es_cfg['container']}@{es_cfg['storage_account']}.dfs.core.windows.net")
    locks = es.take_locks(storage, es_cfg, endpoints)
    try:
        return merge_files(spark, cfg, storage)
    finally:
        for p in locks:
            es.release_lock(storage, p)


def has_receipt(storage, path, version, now=None):
    """Was this exact file already merged into this table less than 24 h ago? Unreadable or missing = no."""
    try:
        old = json.loads(storage.read(path))
        age = (now or dt.datetime.now(dt.UTC)) - dt.datetime.fromisoformat(old["at"])
        return age < dt.timedelta(hours=RECEIPT_MAX_HOURS) and all(old.get(k) == v for k, v in version.items())
    except Exception:  # noqa: BLE001 - any doubt means: merge again
        return False


def merge_files(spark, cfg, storage):
    here = os.path.dirname(os.path.abspath(globals().get("__file__", "x")))  # no __file__ in a notebook: use its folder
    with open(os.path.join(here, "erp_catalog.json")) as f:
        catalog = json.load(f)
    header_key = {m["table"]: m["key"] for m in catalog.values()}
    known = {t for m in catalog.values() if m["kind"] != "report"
             for t in [m["table"], *(c["table"] for c in m["children"].values())]}
    want = {t.strip() for t in cfg["only"].split(",") if t.strip()}
    started = time.time()
    # binaryFile only lists the files here; "*.parquet" does not descend into _backup/ or firebird/
    found = spark.read.format("binaryFile").load(cfg["source"] + "/*.parquet")
    files = {r.path.rsplit("/", 1)[1][: -len(".parquet")]: r
             for r in found.select("path", "modificationTime", "length").collect()}
    if not want:  # everything: only the catalog's files, and say what does not match
        if extra := sorted(set(files) - known):
            print(f"WARNING: {len(extra)} unexpected files were not loaded: {', '.join(extra)}")
        if gone := sorted(known - set(files)):
            print(f"WARNING: {len(gone)} catalog tables have no file: {', '.join(gone)}")
    base = lock_targets(cfg, catalog)[0]["base_path"]
    failed, done, skipped = [], 0, 0
    for table in sorted(set(files) & (want or known)):
        source, t0 = files[table], time.time()
        tgt = cfg["catalog"] + "." + cfg["schema"] + "." + table
        receipt = f"{base}/_receipts/{table}.json"
        version = {"file": f"{source.modificationTime.isoformat()}/{source.length}", "target": tgt,
                   "host": cfg.get("host")}
        if not cfg.get("force") and has_receipt(storage, receipt, version):
            print(f"{table}: unchanged since its last push, skipped", flush=True)
            skipped += 1
            continue
        try:
            report = merge_one(spark, tgt, source.path, header_key.get(table))
        except Exception as e:  # noqa: BLE001 - one bad table must not stop the rest
            failed.append(table)  # no receipt: the next push tries again
            print(f"{table}: FAILED {type(e).__name__}: {(str(e).splitlines() or [''])[0][:300]}", flush=True)
            continue
        done += 1
        print(f"{table}: {report} ({time.time() - t0:.0f}s)", flush=True)
        try:
            storage.write(receipt, json.dumps({**version, "at": dt.datetime.now(dt.UTC).isoformat()}).encode())
        except Exception as e:  # noqa: BLE001 - the table is merged; it is only merged again next time
            print(f"{table}: WARNING: merged, but the receipt was not saved: {type(e).__name__}")
    print(f"\n{done} tables merged, {skipped} unchanged, {len(failed)} failed in {time.time() - started:.0f}s")
    if not done and not failed and not skipped:
        print("WARNING: no file matched the chosen tables, nothing was loaded")
    if failed:
        raise RuntimeError(f"Failed: {failed}")  # makes a Databricks job show as failed


def lock_targets(cfg, catalog):
    """(erp_sync-style cfg for the storage, ERP tables to lock) for the tables this push will load."""
    m = re.fullmatch(r"abfss://([^@/]+)@([^./]+)\.dfs\.core\.windows\.net/(.+)", cfg["source"].rstrip("/"))
    if not m:
        sys.exit("source must look like abfss://<container>@<account>.dfs.core.windows.net/<folder>")
    owner = {t: e for e, c in catalog.items() for t in [c["table"], *(k["table"] for k in c["children"].values())]}
    want = {t.strip() for t in cfg["only"].split(",") if t.strip()}
    endpoints = {owner[t] for t in want if t in owner} if want else {e for e, c in catalog.items() if c["kind"] != "report"}
    return {"container": m[1], "storage_account": m[2], "base_path": m[3]}, sorted(endpoints)


def main(cfg=SETTINGS):
    import keyring
    from databricks.connect import DatabricksSession  # not needed inside a notebook: use load(spark) there

    import erp_sync as es  # only on a computer: the lock is a file in Azure, taken with your az login

    token = keyring.get_password("databricks", "token")
    if not token:
        sys.exit("Databricks token not found in Keychain (service 'databricks', name 'token'). See the top of this file.")
    es_cfg, endpoints = lock_targets(cfg, es.load_catalog())
    storage = es.azure_storage(es_cfg)
    locks = es.take_locks(storage, es_cfg, endpoints)  # refuses if a sync or another push holds one of these tables
    try:
        load(DatabricksSession.builder.remote(host=f"https://{cfg['host']}", token=token, serverless=True).getOrCreate(), cfg, storage)
    finally:
        for p in locks:
            es.release_lock(storage, p)


def cli(argv=None):
    """Command line -> the settings for main()."""
    p = argparse.ArgumentParser(description="erp_raw files on Azure -> Delta tables in Databricks.", allow_abbrev=False)
    p.add_argument("--customer", default=customer.DEFAULT, help="folder name under customers/ (default: %(default)s)")
    p.add_argument("--force", action="store_true", help="also load files that have not changed since their last push")
    args = p.parse_args(argv)
    return {**SETTINGS, **customer.databricks_settings(args.customer), "force": args.force}


if __name__ == "__main__":
    main(cli())
