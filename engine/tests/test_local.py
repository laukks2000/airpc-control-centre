"""Offline checks for erp_sync.py: retry of a non-JSON reply, and deletes inside the scanned window.

Run:  uv run python engine/tests/test_local.py      (no ERP or Azure access needed)
"""

import datetime as dt
import json
import os
import sys
import tempfile
from pathlib import Path

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # the engine modules are flat in engine/

import erp_sync as es

# ---- fix 6: HTTP 200 with an HTML page is retried, not fatal
class R:
    def __init__(s, status, text, js=None): s.status_code, s.text, s.content, s._js, s.headers = status, text, text.encode(), js, {}
    def json(s):
        if s._js is None: raise json.JSONDecodeError("Expecting value", s.text, 0)
        return s._js
seq = [R(200, "<html>maintenance</html>"), R(200, '{"data":[{"a":1}]}', {"data":[{"a":1}]})]
c = es.ErpClient("https://x", "a", "b", "r", "s", max_tries=3)
c.http.get = lambda url, headers, timeout: seq.pop(0)
es.time.sleep = lambda s: None
assert c.get("/p") == {"data": [{"a": 1}]} and not seq
c2 = es.ErpClient("https://x", "a", "b", "r", "s", max_tries=2); c2.http.get = lambda url, headers, timeout: R(200, "<html>")
try: c2.get("/p"); raise SystemExit("should have failed")
except es.ErpApiError as e: assert "not JSON" in str(e), e
print("fix 6 OK: retried then succeeded; gave a clear error when it never recovers")

# ---- fix 4: a record deleted in the ERP inside the window is now removed (and one outside is untouched)
cat = {"doc": {"kind": "document", "table": "doc", "key": "dockey", "children": {},
               "columns": [{"name": "dockey", "type": "BIGINT"}, {"name": "docdate", "type": "DATE"}]}}
st = es.LocalStorage(tempfile.mkdtemp())
cfg = dict(es.SETTINGS, base_path="b", date_from="2025-01-01", date_to="2025-01-01", pause_seconds=0, max_workers=1, chunk_size=100, recheck_days=0, full_refresh=False)
day = lambda d: dt.date.fromisoformat(d)
rows = [{"dockey": i, "docdate": "2025-01-01"} for i in range(1, 21)]            # 20 in the window
class Erp:
    def __init__(s, rows): s.rows = rows
    def get(s, path, params=None):
        if params is None:  # lookup by key, asked before a delete
            return {"data": [r for r in s.rows if str(r["dockey"]) == path.rsplit("/", 1)[1]]}
        got = [r for r in s.rows if r["docdate"] == params["docdate"]][params["offset"]:params["offset"] + 50]
        return {"pagination": {"limit": 50}, "data": got}
es._sync_module(Erp(rows), st, cat, "doc", dict(cfg))                              # first load: 20 rows
outside = pa.table({"dockey": pa.array([99], pa.int64()), "docdate": pa.array([day("2024-06-01")], pa.date32()),
                    "_row_hash": ["x"], "_synced_at": pa.array([dt.datetime.now(dt.UTC)], pa.timestamp("us", tz="UTC"))})
cur = es.read_parquet(st, "b/doc.parquet"); es.write_parquet(st, "b/doc.parquet", pa.concat_tables([cur, outside.cast(cur.schema)]))
s = es._sync_module(Erp([r for r in rows if r["dockey"] != 7]), st, cat, "doc", dict(cfg))   # ERP now lacks dockey 7
keys = sorted(es.read_parquet(st, "b/doc.parquet")["dockey"].to_pylist())
assert s["deleted"] == 1 and 7 not in keys and 99 in keys and len(keys) == 20, (s["deleted"], keys)
print("fix 4 OK: deleted 1 inside the window, kept the record dated outside it")

# ---- the delete guard: a short ERP answer deletes nothing; guard 0 would have deleted all
ex = {k: "h" for k in range(10)}
ch, de, w = es.plan_changes({}, ex, False, 90)
assert de == [] and w, "empty ERP answer must not delete"
assert es.plan_changes({k: "h" for k in range(9)}, ex, False, 90)[1] == [9]
assert len(es.plan_changes({}, ex, False, 0)[1]) == 10  # why app.py refuses guard 0
print("guard OK")

# ---- push to Databricks: which files are named, and what a failed push does to the run
cat2 = {"doc": {"table": "doc", "children": {"lines": {"table": "doc_lines"}}}, "tag": {"table": "tag", "children": {}}}
assert es.push_tables(cat2, ["doc", "tag"]) == "doc,doc_lines,tag"
import databricks_load as dl
seen = {}
dl.main = lambda c: seen.update(c)
es.push_databricks(dict(es.SETTINGS, catalog="c", schema="s", host="h.azuredatabricks.net"), es.LocalStorage("/x"), cat2, ["doc"])
assert seen["only"] == "doc,doc_lines" and seen["source"] == "/x/erp_raw" and seen["catalog"] == "c", seen
print("push OK")

# ---- recheck_days: a line-only edit on a document inside the last N days is picked up, even if the period is just yesterday
today = es.parse_day("today")
d1, d5 = (today - dt.timedelta(days=1)).isoformat(), (today - dt.timedelta(days=5)).isoformat()
cat3 = {"doc": {"kind": "document", "table": "doc", "key": "dockey", "columns": [{"name": "dockey", "type": "BIGINT"}, {"name": "docdate", "type": "DATE"}],
                "children": {"lines": {"table": "doc_lines", "columns": [{"name": "dtlkey", "type": "BIGINT"}, {"name": "qty", "type": "BIGINT"}]}}}}
heads = [{"dockey": 1, "docdate": d1}, {"dockey": 2, "docdate": d5}]
qty = {1: 10, 2: 20}
class Erp3:
    def get(s, path, params=None):
        if params and "docdate" in params:
            return {"pagination": {"limit": 50}, "data": [h for h in heads if h["docdate"] == params["docdate"]][params["offset"]:]}
        k = int(path.rsplit("/", 1)[1])
        return {"data": dict(heads[k - 1], lines=[{"dtlkey": k * 10, "qty": qty[k]}])}
st3 = es.LocalStorage(tempfile.mkdtemp())
c3 = dict(es.SETTINGS, base_path="b", pause_seconds=0, max_workers=1, chunk_size=100, full_refresh=False, recheck_days=0, date_from=d5, date_to=d1)
es._sync_module(Erp3(), st3, cat3, "doc", dict(c3))                                # first load: both documents and their lines
qty[2] = 99                                                                        # a line of document 2 is edited in the ERP; its header does not change
es._sync_module(Erp3(), st3, cat3, "doc", dict(c3, date_from=d1, date_to=d1))      # period = yesterday only, no recheck: document 2 is out of reach
assert {r["dtlkey"]: r["qty"] for r in es.read_parquet(st3, "b/doc_lines.parquet").to_pylist()}[20] == 20
es._sync_module(Erp3(), st3, cat3, "doc", dict(c3, date_from=d1, date_to=d1, recheck_days=7))   # same period, recheck 7 days
got = {r["dtlkey"]: r["qty"] for r in es.read_parquet(st3, "b/doc_lines.parquet").to_pylist()}
assert got == {10: 10, 20: 99}, got
print("recheck OK")

# ---- Databricks: when a file may delete rows, and which locks block a push
import databricks_load as dl
assert dl.should_prune(0, 0) and dl.should_prune(5, 0)                 # empty table: nothing to protect
assert dl.should_prune(90, 100) and not dl.should_prune(89, 100)       # 90% is the line
assert not dl.should_prune(0, 10)                                      # an empty file never deletes a filled table
now = dt.datetime.now(dt.UTC)
lock = lambda ep, hours: (f"abfss://c@a.dfs.core.windows.net/erp_raw/_staging/{ep}/RUNNING", json.dumps({"host": "AirPC2", "since": (now - dt.timedelta(hours=hours)).isoformat()}).encode())
items = [lock("batch", 1), lock("customer", 1), lock("old", 30), (lock("bad", 0)[0], b"not json")]
paths = lambda want: [p.split("/")[-2] for p in dl.fresh_locks(items, want, now)]
assert paths({"customer", "customer_sdsbranch"}) == ["customer"]       # only the tables being pushed count (a line table maps to its parent)
assert paths({"currency"}) == []                                       # AirPC2 on `batch` does not block currency
assert paths(set()) == ["bad", "batch", "customer"]                    # push of everything: all live locks; the 30 h one is dead, the unreadable one counts
# take_locks: all or nothing, so two computers can work on different tables
ls = es.LocalStorage(tempfile.mkdtemp())
lc = {"base_path": "b"}
held = es.take_locks(ls, lc, ["x", "y"])
try:
    es.take_locks(ls, lc, ["z", "x"]); raise SystemExit("x is locked: should have failed")
except es.ErpApiError:
    pass
assert not ls.exists("b/_staging/z/RUNNING"), "z must not stay locked when the set could not be taken"
assert es.take_locks(ls, lc, ["z"])                                    # a different table is free while x and y are held
for p in held:
    es.release_lock(ls, p)
assert es.take_locks(ls, lc, ["x"])                                    # free again once released
print("locks OK")

# ---- fakes shared by the checks below
def fresh_store():
    return es.LocalStorage(tempfile.mkdtemp())


def sync_cfg(**over):
    return dict(es.SETTINGS, base_path="b", date_from="2025-01-01", date_to="2025-01-01", pause_seconds=0,
                max_workers=1, chunk_size=100, recheck_days=0, full_refresh=False, **over)


DOC = {"doc": {"kind": "document", "table": "doc", "key": "dockey", "children": {},
               "columns": [{"name": "dockey", "type": "BIGINT"}, {"name": "docdate", "type": "DATE"}]}}
DOC_LINES = {"doc": dict(DOC["doc"], children={"lines": {"table": "doc_lines", "columns": [{"name": "dtlkey", "type": "BIGINT"}]}})}


class Docs:
    """Lists `keys` on 2025-01-01; a lookup by key answers from `detail` (missing = no such record)."""
    def __init__(s, keys, detail=None):
        s.rows, s.detail = [{"dockey": k, "docdate": "2025-01-01"} for k in keys], detail or {}

    def get(s, path, params=None):
        if params is not None:
            return {"pagination": {"limit": 50}, "data": s.rows[params["offset"]:]}
        got = s.detail.get(int(path.rsplit("/", 1)[1]), [])
        if isinstance(got, Exception):
            raise got
        return {"data": got}


# ---- a Stop during an upload leaves the old file whole (Azure empties a file before filling it)
def check_write():
    class File:
        def __init__(s, fs, path): s.fs, s.path = fs, path
        def upload_data(s, data, overwrite):
            s.fs.files[s.path] = b""
            if s.fs.stop:
                raise KeyboardInterrupt
            s.fs.files[s.path] = data
        def rename_file(s, new_name):
            assert new_name.startswith("erp/"), new_name  # Azure wants container/path
            s.fs.files[new_name[4:]] = s.fs.files.pop(s.path)

    class Fs:
        file_system_name, stop = "erp", False
        def __init__(s): s.files = {}
        def get_file_client(s, path): return File(s, path)

    az = object.__new__(es.AdlsStorage)
    az.fs = fs = Fs()
    az.write("erp_raw/x.parquet", b"old")
    assert fs.files == {"erp_raw/x.parquet": b"old"}, fs.files
    fs.stop = True
    try:
        az.write("erp_raw/x.parquet", b"new")
        raise AssertionError("should have stopped")
    except KeyboardInterrupt:
        pass
    assert fs.files["erp_raw/x.parquet"] == b"old", fs.files
    assert not [p for p in fs.files if p != "erp_raw/x.parquet" and p.endswith((".parquet", "RUNNING"))], fs.files
    print("write OK")


# ---- a full ERP: only the tables that finished are pushed; the rest are reported
def check_full_erp():
    names = ("aa", "bb", "cc")
    cat = {n: {"kind": "master", "table": n, "key": "code", "children": {}, "columns": [{"name": "code", "type": "STRING"}]} for n in names}

    class Erp:
        def get(s, path, params=None):
            if path != "/aa":
                raise es.ErpConnectionLimit("full")
            return {"pagination": {"limit": 50}, "data": [{"code": "1"}]}
        def close(s): pass

    pushed, real = [], (es.load_catalog, es.azure_storage, es.erp_client, es.push_databricks)
    es.load_catalog, es.azure_storage, es.erp_client = lambda: cat, lambda c: fresh_store(), lambda c: Erp()
    es.push_databricks = lambda cfg, storage, catalog, modules: pushed.extend(modules)
    try:
        es.main(sync_cfg(mode="sync", modules="aa,bb,cc", push_databricks=True))
        raise AssertionError("should have failed")
    except SystemExit as e:
        assert "'bb'" in str(e) and "'cc'" in str(e) and "'aa'" not in str(e), e
    finally:
        es.load_catalog, es.azure_storage, es.erp_client, es.push_databricks = real
    assert pushed == ["aa"], pushed
    print("full ERP OK")


# ---- a record missing from the list is deleted only if the ERP also has no record under its key
def check_confirm_delete():
    cat = {"m": {"kind": "master", "table": "m", "key": "code", "children": {},
                 "columns": [{"name": "code", "type": "STRING"}, {"name": "name", "type": "STRING"}]}}
    rows = {str(i): {"code": str(i), "name": "old"} for i in range(40)}  # 36 of 40 listed: not under the 90% guard

    class Erp:
        def __init__(s, listed, by_key): s.listed, s.by_key = listed, by_key
        def get(s, path, params=None):
            if params is not None:
                return {"pagination": {"limit": 50}, "data": s.listed[params["offset"]:]}
            got = s.by_key.get(path.rsplit("/", 1)[1], [])
            if isinstance(got, Exception):
                raise got
            return {"data": got}

    st = fresh_store()
    es._sync_module(Erp(list(rows.values()), {}), st, cat, "m", sync_cfg())
    listed = [r for k, r in rows.items() if k not in ("5", "6", "7", "8")]
    # "5" is gone, "6" is still there (the list skipped it), "7" cannot be looked up, "8" is answered with another record
    by_key = {"6": {"code": "6", "name": "new"}, "7": es.ErpApiError("HTTP 404"), "8": {"code": "0", "name": "other"}}
    s = es._sync_module(Erp(listed, by_key), st, cat, "m", sync_cfg())
    got = {r["code"]: r["name"] for r in es.read_parquet(st, "b/m.parquet").to_pylist()}
    assert s["deleted"] == 1 and len(got) == 39 and "5" not in got and got["6"] == "new" and got["7"] == got["8"] == got["0"] == "old", (s, got)
    assert any("404" in w for w in s["warnings"]), s["warnings"]
    print("confirm delete OK")


# ---- if every line fetch fails, the table failed; if some are saved, it is a warning
def check_lines_fail():
    down = es.ErpApiError("HTTP 403")
    s = es._sync_module(Docs([1, 2], {1: {"dockey": 1, "lines": []}, 2: down}), fresh_store(), DOC_LINES, "doc", sync_cfg())
    assert s["changed"] == 1 and s["warnings"], s
    try:
        es._sync_module(Docs([1, 2], {1: down, 2: down}), fresh_store(), DOC_LINES, "doc", sync_cfg())
        raise AssertionError("nothing was saved: should have failed")
    except es.ErpApiError as e:
        assert "403" in str(e), e
    print("failed lines OK")


# ---- a chunk saved by a stopped run must not bring back a record the ERP has since deleted
def check_stale_chunk():
    st = fresh_store()
    es.save_chunk(st, sync_cfg(), DOC["doc"], "doc", [1], {1: {"dockey": 1, "docdate": "2025-01-01"}},
                  {1: "h"}, {}, "BIGINT", dt.datetime.now(dt.UTC), [])
    s = es._sync_module(Docs([2]), st, DOC, "doc", sync_cfg())
    keys = es.read_parquet(st, "b/doc.parquet")["dockey"].to_pylist()
    assert s["deleted"] == 1 and keys == [2], (s["deleted"], keys)
    print("stale chunk OK")


# ---- the lock is renewed after every saved chunk, so a long run is not taken for a dead one
def check_lock_renewed():
    st, written = fresh_store(), []
    write = st.write

    def spy(path, data):
        if path.endswith("/RUNNING"):
            written.append(json.loads(data))
        write(path, data)

    st.write = spy
    es.sync_module(Docs([1, 2]), st, DOC, "doc", sync_cfg() | {"chunk_size": 1})
    assert len(written) == 3 and {w["pid"] for w in written} == {os.getpid()}, written
    assert written[-1]["since"] > written[0]["since"], written
    print("lock renewed OK")


for check in (check_write, check_full_erp, check_confirm_delete, check_lines_fail, check_stale_chunk, check_lock_renewed):
    check()

# ---- customer config and command line: nothing here touches the network
import customer

assert es.cli([]) == es.cli(["--customer", "ninamaju"])
assert es.cli([])["storage_account"] == "ninamaju" and es.cli([])["catalog"] == dl.SETTINGS["catalog"]
assert es.cli([])["modules"] == es.SETTINGS["modules"]                  # customer.json's "modules" must not replace the ERP tables
assert dl.cli([])["source"] == "abfss://erp@ninamaju.dfs.core.windows.net/erp_raw"
for name in ("nobody", "../ninamaju"):
    try:
        customer.load(name); raise AssertionError(name)
    except SystemExit as e:
        assert "No config" in str(e), e
print("config OK")
