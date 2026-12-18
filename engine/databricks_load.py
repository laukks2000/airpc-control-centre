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
Tables filled from Firebird by firebird-sync after its historical load change by APPEND-ONLY change files instead
(erp_raw/_changes/, see apply_changes below). Once a table has had a change applied, this full-file merge skips it: the
base file is older than the changes, and a prune or an UPDATE SET * from it would undo them (--force loads it anyway).
After a table is merged a receipt is written to <source>/_receipts/<table>.json; the same file is then skipped for 24 h
(--force loads it anyway).

Run it on Databricks compute (the SQL warehouse cannot run PySpark):
  * notebook or job: upload this file, erp_sync.py, customer.py and erp_catalog.json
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
import hashlib
import json
import os
import re
import sys
import time

import customer

SETTINGS = {
    "only": "",  # "" = every table, or e.g. "customer,currency" to try a few first
    "force": False,  # True (--force) = also load files that match their receipt
    # source (abfss folder), catalog, schema and host (workspace host, not a secret) are in customer.py
    **customer.databricks_settings(),
}


GUARD = 0.9  # shortcut: one fixed share for every table; make it a setting if a table legitimately shrinks more
RECEIPT_MAX_HOURS = 24  # an unchanged file is merged again after this, so a direct edit in Delta is looked at


def should_prune(n_src, n_tgt):
    """May rows missing from the file be deleted from the table? Only if the file still looks complete."""
    return n_tgt == 0 or n_src >= n_tgt * GUARD


def merge_one(spark, tgt, path, header_key, keep=()):
    """MERGE one erp_raw file into its Delta table `tgt`. Returns a short text for the report.
    `keep` = columns an update must not touch (api and carry columns: the file has no real value for them)."""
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
    sets = "*" if not keep else ", ".join(f"t.{c} = s.{c}" for c in src.columns if c not in keep and c != key)
    r = spark.sql(f"MERGE INTO {tgt} t USING erp_src s ON t.{key} = s.{key} "
                  f"WHEN MATCHED AND {newer} THEN UPDATE SET {sets} WHEN NOT MATCHED THEN INSERT *"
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
    owned = set((json.loads(storage.read(f"{base}/_changes/_applied.json")) if storage.exists(f"{base}/_changes/_applied.json") else {}).get("tables", []))
    failed, done, skipped = [], 0, 0
    for table in sorted(set(files) & (want or known)):
        source, t0 = files[table], time.time()
        tgt = cfg["catalog"] + "." + cfg["schema"] + "." + table
        if table in owned and not cfg.get("force"):
            print(f"{table}: changes were applied to it: the base file is not merged again (--force to do it anyway)", flush=True)
            skipped += 1
            continue
        side = f"{base}/_changes/_columns/{table}.json"
        keep = json.loads(storage.read(side))["keep"] if storage.exists(side) else ()
        receipt = f"{base}/_receipts/{table}.json"
        version = {"file": f"{source.modificationTime.isoformat()}/{source.length}", "target": tgt,
                   "host": cfg.get("host")}
        if not cfg.get("force") and has_receipt(storage, receipt, version):
            print(f"{table}: unchanged since its last push, skipped", flush=True)
            skipped += 1
            continue
        try:
            report = merge_one(spark, tgt, source.path, header_key.get(table), keep)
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


# ============================================================================ append-only changes
# firebird-sync writes, per run: erp_raw/_changes/<table>/<run_id>.parquet files and ONE manifest
# erp_raw/_changes/_manifests/<seq>-<run_id>.json (rows, bytes, sha256 per file, "prior" = the manifest before it).
# apply_changes applies the manifests strictly in order and records the last one in erp_raw/_changes/_applied.json.
# The files carry only the columns Firebird wrote, so an update lists exactly those: api and carry columns, which the
# file does not have, keep their stored value (for lines too: by dtlkey/autokey).
# shortcut: the Spark statements below have never run on a cluster (written offline); the planning, verification and SQL
# text are covered by tests. Try it on a copy of one table first.

META = ("_op", "_run_id")
PUBLISH_TOGETHER = ("salesorder", "deliveryorder", "salesinvoice")  # as in erp_sync: applied together, after the rest
APPLY_LOCK_MAX_HOURS = 2


class ChangesError(Exception):
    pass


def seq_of(name):
    return int(name.rsplit("/", 1)[-1].split("-", 1)[0])


def verify_file(entry, data, rows=None):
    """Does a change file match what its manifest says (size and sha256; the row count when given)? Raises ChangesError."""
    if len(data) != entry["bytes"] or hashlib.sha256(data).hexdigest() != entry["sha256"]:
        raise ChangesError(f"{entry['path']}: size or sha256 differ from the manifest (bytes {len(data)}/{entry['bytes']})")
    if rows is not None and rows != entry["rows"]:
        raise ChangesError(f"{entry['path']}: {rows} rows, the manifest says {entry['rows']}")


def pending(names, last):
    """The manifest names after `last` (None = from the start), oldest first."""
    return sorted((n for n in names if last is None or seq_of(n) > seq_of(last)), key=seq_of)


def check_chain(docs, last):
    """Each manifest must point at the one before it (the last applied, for the first). A gap or a fork stops the apply."""
    prior = last
    for d in docs:
        if d["prior"] != prior:
            raise ChangesError(f"{d['name']} follows {d['prior']}, not {prior}: a manifest is missing or two runs forked the chain")
        prior = d["name"]


def verified_prefix(store, names, last, say=print):
    """The manifests, in order, up to the first that fails a check (the chain or any of its files). Nothing from a failed
    manifest, or after it, is applied. Returns (docs, error text or None)."""
    docs = []
    for n in pending(names, last):
        try:
            d = store.manifest(n)
            check_chain([d], docs[-1]["name"] if docs else last)
            for f in d["files"]:
                data = store.bytes(f["path"])
                verify_file(f, data)  # size and sha256 first: a damaged file may not even open as Parquet
                verify_file(f, data, store.rows(f["path"], data))
        except Exception as e:  # noqa: BLE001 - any doubt about a manifest stops the apply at it
            return docs, f"{n}: {type(e).__name__}: {str(e)[:300]}"
        docs.append(d)
    return docs, None


def plan_batch(docs):
    """{endpoint: {"header": {...}, "lines": {table: {...}}, "api": [...]}} for the verified manifests, with the files
    of every table in order. Pure: no Spark."""
    out = {}
    for d in docs:
        for f in d["files"]:
            ep = out.setdefault(f["endpoint"], {"header": None, "lines": {}, "api": []})
            if f["kind"] == "header":
                ep["header"] = ep["header"] or {"table": f["table"], "key": f["key"], "files": [], "children": {}}
                ep["header"]["files"].append(f["path"])
                ep["header"]["children"].update(f.get("children", {}))
            elif f["kind"] == "line":
                ep["lines"].setdefault(f["table"], {"key": f["key"], "files": []})["files"].append(f["path"])
            else:
                ep["api"].append({"table": f["table"], "key": f["key"], "files": [f["path"]], "kind": f["kind"]})
    return out


def order_endpoints(plan):
    """Endpoints in apply order: the publish-together group last, so it goes out as one step."""
    return sorted(plan, key=lambda e: (plan[e]["header"] and plan[e]["header"]["table"] in PUBLISH_TOGETHER, e))


def _sets(cols):
    return ", ".join(f"t.{c} = s.{c}" for c in cols)


def header_merge_sql(tgt, key, cols):
    """One MERGE for a batch of header changes (one row per key). The DELETE clause is first; a NULL stored hash or
    timestamp counts as older (<=> is NULL-safe); only the columns the file carries are named."""
    cols = [c for c in cols if c != key and c not in META]
    newer = "(s._synced_at > t._synced_at OR t._synced_at IS NULL)"
    return (f"MERGE INTO {tgt} t USING erp_chg_h s ON t.{key} = s.{key} "
            f"WHEN MATCHED AND s._op = 'delete' AND {newer} THEN DELETE "
            f"WHEN MATCHED AND s._op = 'upsert' AND {newer} AND NOT (s._row_hash <=> t._row_hash) THEN UPDATE SET {_sets(cols)} "
            f"WHEN NOT MATCHED AND s._op = 'upsert' THEN INSERT ({key}, {', '.join(cols)}) "
            f"VALUES (s.{key}, {', '.join('s.' + c for c in cols)})")


def api_merge_sql(tgt, key, cols):
    """Only this table's api columns, only rows that exist: an api file never inserts and never touches other columns."""
    cols = [c for c in cols if c != key and not c.startswith("_")]
    return f"MERGE INTO {tgt} t USING erp_chg_api s ON t.{key} = s.{key} WHEN MATCHED THEN UPDATE SET {_sets(cols)}"


def read_files(spark, paths):
    """The change files as one DataFrame (columns united; a column some file lacks is NULL there)."""
    from functools import reduce

    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), [spark.read.parquet(p) for p in paths])


def apply_endpoint(spark, tgt_of, ep, say=print):
    """Apply one endpoint's batch: lines first, then the header (as erp_sync's merge does). Returns the tables touched."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    h = ep["header"]
    touched = []
    if h:
        key, tgt = h["key"], tgt_of(h["table"])
        win = Window.partitionBy(key).orderBy(F.col("_synced_at").desc(), F.col("_run_id").desc())
        latest = read_files(spark, h["files"]).withColumn("_rn", F.row_number().over(win)).where("_rn = 1").drop("_rn")
        cur = spark.table(tgt).select(F.col(key).alias("_k"), F.col("_synced_at").alias("_ts"), F.col("_row_hash").alias("_th"))
        todo = (latest.join(cur, latest[key] == cur["_k"], "left")
                .where("(_op = 'delete' AND _k IS NOT NULL AND (_synced_at > _ts OR _ts IS NULL)) OR "
                       "(_op = 'upsert' AND (_k IS NULL OR ((_synced_at > _ts OR _ts IS NULL) AND NOT (_row_hash <=> _th))))")
                .select(*latest.columns).cache())
        parents = [r[0] for r in todo.select(key).collect()]
        if parents:  # lines of the winning version of each applicable header; none for a delete
            todo.createOrReplaceTempView("erp_chg_h")
            for lt, info in h["children"].items():
                ltgt, k2 = tgt_of(lt), info.get("key")
                new = None
                if lt in ep["lines"]:
                    won = todo.where("_op = 'upsert'").select(F.col(key).alias("_wk"), F.col("_run_id").alias("_wr"))
                    ldf = read_files(spark, ep["lines"][lt]["files"])
                    new = ldf.join(won, (ldf["_parent_key"] == won["_wk"]) & (ldf["_run_id"] == won["_wr"])).drop("_wk", "_wr", *META)
                sch = spark.table(ltgt).schema
                tcols = sch.names
                if new is None:
                    new = spark.table(ltgt).limit(0)
                keep = [c for c in tcols if c not in new.columns]  # carry and api columns: the stored value stays
                if keep and k2 and k2 in new.columns:
                    old = spark.table(ltgt).where(F.col("_parent_key").isin(parents)).select(k2, *keep)
                    new = new.join(old, k2, "left")
                else:  # no row id to match the old lines on: those columns are empty in the replaced lines
                    for c in keep:
                        new = new.withColumn(c, F.lit(None).cast(sch[c].dataType))
                new.select(*tcols).writeTo(ltgt).overwrite(F.col("_parent_key").isin(parents))
                touched.append(lt)
        tcols = spark.table(tgt).columns
        cols = [c for c in latest.columns if c in tcols]
        todo.createOrReplaceTempView("erp_chg_h")
        r = spark.sql(header_merge_sql(tgt, key, cols)).collect()[0]
        say(f"{h['table']}: updated {r['num_updated_rows']:,}, inserted {r['num_inserted_rows']:,}, deleted {r['num_deleted_rows']:,}")
        touched.append(h["table"])
    for a in ep["api"]:
        tgt = tgt_of(a["table"])
        df = read_files(spark, a["files"])
        win = Window.partitionBy(a["key"]).orderBy(F.col("_synced_at").desc())
        df = df.withColumn("_rn", F.row_number().over(win)).where("_rn = 1").drop("_rn")
        df.createOrReplaceTempView("erp_chg_api")
        spark.sql(api_merge_sql(tgt, a["key"], [c for c in df.columns if c in spark.table(tgt).columns]))
        touched.append(a["table"])
    return touched


class LocalStore:
    """The change store over a folder (the tests). SparkStore below does the same through Spark and dbutils."""

    def __init__(self, root, base="erp_raw"):
        self.root, self.base = root, base

    def _p(self, rel):
        return os.path.join(self.root, rel)

    def manifests(self):
        d = self._p(f"{self.base}/_changes/_manifests")
        return sorted((n for n in os.listdir(d) if n.endswith(".json")), key=seq_of) if os.path.isdir(d) else []

    def manifest(self, name):
        with open(self._p(f"{self.base}/_changes/_manifests/{name}")) as f:
            return json.load(f)

    def bytes(self, path):
        with open(self._p(path), "rb") as f:
            return f.read()

    def rows(self, path, data):
        import io

        import pyarrow.parquet as pq

        return pq.read_metadata(io.BytesIO(data)).num_rows

    def applied(self):
        p = self._p(f"{self.base}/_changes/_applied.json")
        if not os.path.exists(p):
            return None
        with open(p) as f:
            return json.load(f)

    def write_applied(self, doc):
        p = self._p(f"{self.base}/_changes/_applied.json")
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w") as f:
            json.dump(doc, f)

    def take_lock(self):
        p = self._p(f"{self.base}/_changes/APPLYING")
        os.makedirs(os.path.dirname(p), exist_ok=True)
        try:
            with open(p, "x") as f:
                json.dump({"since": dt.datetime.now(dt.UTC).isoformat()}, f)
        except FileExistsError:
            return False
        return True

    def release_lock(self):
        os.remove(self._p(f"{self.base}/_changes/APPLYING"))


class SparkStore:
    """The same, on Databricks: files are read with binaryFile (their bytes, for the sha256) and written with dbutils."""

    def __init__(self, spark, cfg):
        from pyspark.dbutils import DBUtils

        es_cfg = lock_targets(cfg, {})[0]
        self.spark, self.fs = spark, DBUtils(spark).fs
        self.root = f"abfss://{es_cfg['container']}@{es_cfg['storage_account']}.dfs.core.windows.net"
        self.base = es_cfg["base_path"]

    def _full(self, rel):
        return f"{self.root}/{rel}"

    def _bytes(self, rel):
        return bytes(self.spark.read.format("binaryFile").load(self._full(rel)).select("content").first()[0])

    def manifests(self):
        from pyspark.errors import AnalysisException

        try:
            rows = self.spark.read.format("binaryFile").load(self._full(f"{self.base}/_changes/_manifests/*.json")).select("path").collect()
        except AnalysisException as e:
            if "PATH_NOT_FOUND" not in str(e) and "Path does not exist" not in str(e):
                raise
            return []
        return sorted((r.path.rsplit("/", 1)[1] for r in rows), key=seq_of)

    def manifest(self, name):
        return json.loads(self._bytes(f"{self.base}/_changes/_manifests/{name}"))

    def bytes(self, path):
        return self._bytes(path)

    def rows(self, path, data):
        return self.spark.read.parquet(self._full(path)).count()

    def applied(self):
        p = f"{self.base}/_changes/_applied.json"
        try:
            return json.loads(self._bytes(p))
        except Exception as e:
            if "PATH_NOT_FOUND" in str(e) or "Path does not exist" in str(e):
                return None
            raise  # cannot tell whether anything was applied: fail closed

    def write_applied(self, doc):
        self.fs.put(self._full(f"{self.base}/_changes/_applied.json"), json.dumps(doc), True)

    def take_lock(self):
        p = self._full(f"{self.base}/_changes/APPLYING")
        try:
            self.fs.put(p, json.dumps({"since": dt.datetime.now(dt.UTC).isoformat()}), False)
        except Exception as e:
            if "FileAlreadyExists" not in str(e):
                raise
            since = dt.datetime.fromisoformat(json.loads(self.fs.head(p))["since"])
            if dt.datetime.now(dt.UTC) - since < dt.timedelta(hours=APPLY_LOCK_MAX_HOURS):
                return False
            self.fs.put(p, json.dumps({"since": dt.datetime.now(dt.UTC).isoformat()}), True)  # a dead run's: take it over
        return True

    def release_lock(self):
        self.fs.rm(self._full(f"{self.base}/_changes/APPLYING"))


def apply_changes(spark, cfg=SETTINGS, store=None, max_manifests=50, say=print):
    """Apply the committed manifests of firebird-sync, in order, then record the last one. Run it every 5-15 minutes
    as a Databricks job: each run costs cluster time, so a longer interval means fewer, bigger applies (it applies up to
    `max_manifests` per run, all verified first). Raises when a manifest fails its checks; what came before it is applied."""
    store = store or SparkStore(spark, cfg)
    if not store.take_lock():
        say("another apply_changes is running: nothing done")
        return 0
    try:
        applied = store.applied() or {}
        docs, err = verified_prefix(store, store.manifests(), applied.get("last"), say)
        docs = docs[:max_manifests]
        if docs:
            plan = plan_batch(docs)
            tgt_of = lambda table: f"{cfg['catalog']}.{cfg['schema']}.{table}"
            touched = set(applied.get("tables", []))
            for ep in order_endpoints(plan):
                touched |= set(apply_endpoint(spark, tgt_of, plan[ep], say))
            store.write_applied({"last": docs[-1]["name"], "at": dt.datetime.now(dt.UTC).isoformat(), "tables": sorted(touched)})
            say(f"applied {len(docs)} manifests up to {docs[-1]['name']}")
        if err:
            raise ChangesError(f"stopped at {err}")
        return len(docs)
    finally:
        store.release_lock()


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
    import erp_sync as es  # only on a computer: the lock is a file in Azure, taken with your az login
    import keyring
    from databricks.connect import (
        DatabricksSession,  # not needed inside a notebook: use load(spark) there
    )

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
    p.add_argument("--customer", default=customer.DEFAULT, help="a name in customer.py (default: %(default)s)")
    p.add_argument("--force", action="store_true", help="also load files that have not changed since their last push")
    args = p.parse_args(argv)
    return {**SETTINGS, **customer.databricks_settings(args.customer), "force": args.force}


if __name__ == "__main__":
    main(cli())
