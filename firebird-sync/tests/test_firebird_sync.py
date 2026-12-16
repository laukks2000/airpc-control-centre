"""Offline checks for firebird-sync: a fake Firebird (SQLite behind the real SQL) and a local folder for Azure.

Run:  uv run python firebird-sync/tests/test_firebird_sync.py      (no Firebird, ERP, Azure or Databricks access)
"""

import datetime as dt
import json
import os
import re
import sqlite3
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
import fb_map
import fb_source
import firebird_sync as fs

es = fs.es
CAT = es.load_catalog()
MAP = fb_map.load_map(os.path.join(HERE, "..", "firebird_map.json"), CAT)
DB = r"C:\Test\Company\TEST.FDB"  # not the real path
EPOCH = dt.datetime(1970, 1, 1)


# ---------------------------------------------------------------- the fake Firebird
class FakeCursor:
    def __init__(self, world):
        self.w, self.c, self.rows, self.description = world, world.db.cursor(), None, None

    def execute(self, sql, params=()):
        self.rows, self.description = None, None
        if "RDB$GET_CONTEXT" in sql:
            self.rows = [self.w.check]
        elif "CURRENT_TIMESTAMP" in sql:
            self.rows = [(self.w.now,)]
        else:
            m = re.fullmatch(r"SELECT FIRST (\d+) (.*)", sql, re.DOTALL)  # Firebird's FIRST n -> SQLite's LIMIT n
            self.w.sql.append(sql)
            params = [p.isoformat() if isinstance(p, dt.date) else p for p in params]  # SQLite has no date type
            self.c.execute(f"SELECT {m.group(2)} LIMIT {m.group(1)}" if m else sql, params)
            self.description = self.c.description

    def fetchone(self):
        return self.rows[0]

    def fetchall(self):
        return self.rows if self.rows is not None else self.c.fetchall()

    def close(self):
        pass


class FakeCon:
    def __init__(self, world):
        self.w = world
        world.open += 1

    def begin(self, params):
        self.w.begun += 1

    def cursor(self):
        return FakeCursor(self.w)

    def rollback(self):
        self.w.rolled += 1

    def close(self):
        self.w.open -= 1


class GuardedStorage(es.LocalStorage):
    """Fails the test if anything touches Azure while a Firebird connection is open."""

    def __init__(self, root, world):
        super().__init__(root)
        for n in ("write", "read", "read_etag", "create", "replace", "exists", "list", "delete", "delete_folder"):
            setattr(self, n, self._guard(getattr(self, n)))
        self.parquet_writes = 0
        self.world = world

    def _guard(self, fn):
        def run(*a, **k):
            assert not self.world.open, "Azure was used while Firebird was still open"
            if fn.__name__ == "write" and a[0].endswith(".parquet") and "/_staging/" not in a[0]:
                self.parquet_writes += 1
            return fn(*a, **k)

        return run


class World:
    def __init__(self, **over):
        self.now = dt.datetime(2026, 1, 1, 12, 0, 0)
        self.check = ("READER", "NONE", "TRUE", DB, "TCPv4", "TRUE")
        self.open = self.begun = self.rolled = 0
        self.sql = []
        self.db = sqlite3.connect(":memory:")
        self.db.executescript("""
            CREATE TABLE SL_SO (DOCKEY INTEGER, DOCNO TEXT, DOCDATE TEXT, DOCAMT TEXT, UPDATECOUNT INTEGER,
                                LASTMODIFIED INTEGER, CANCELLED INTEGER, ZZ_EXTRA TEXT);
            CREATE TABLE SL_SODTL (DTLKEY INTEGER, DOCKEY INTEGER, SEQ INTEGER, ITEMCODE TEXT, QTY TEXT);""")
        self.u = self.marker(self.now)
        old = dt.date(2025, 6, 1).isoformat()
        for k in range(1, 6):  # five orders; lines 10k+1, 10k+2. Order 3 is the ABC123 of the brief
            self.db.execute("INSERT INTO SL_SO VALUES (?,?,?,?,?,?,?,?)",
                            (k, "ABC123  " if k == 3 else f"SO-{k}", old, "100.5", 1, self.u - 10_000 + k, 0, "x"))
            for j in (1, 2):
                self.db.execute("INSERT INTO SL_SODTL VALUES (?,?,?,?,?)",
                                (10 * k + j, k, j, f"I{j}", "70" if (k, j) == (3, 1) else "5"))
        self.cfg = {**fs.DEFAULTS, "firebirdHost": "fb", "firebirdDatabase": DB, "readerUser": "reader",
                    "pageSize": 2, "recheckDays": 0, "marker_epoch_tz": {"epoch": "1970-01-01T00:00:00", "unit": "s",
                                                                          "utcOffsetHours": 0}, **over}
        self.src = fb_source.Source(self.cfg, lambda: (FakeCon(self), None))
        self.st = GuardedStorage(tempfile.mkdtemp(), self)
        self.ecfg = {"base_path": "erp_raw"}
        self.t = fs.Table("salesorder", CAT, MAP, self.cfg)

    def marker(self, naive):
        return int((naive - EPOCH).total_seconds())

    def run(self, mode, **cfg):
        c = {**self.cfg, **cfg}
        return fs.run_table(mode, self.t, self.src, self.st, c, self.ecfg)

    def table(self, name="salesorder"):
        return es.read_parquet(self.st, f"erp_raw/{name}.parquet").to_pylist()


def key_rows(rows, col="dockey"):
    out = {}
    for r in rows:
        out.setdefault(r[col], []).append(r)
    return out


# ---------------------------------------------------------------- 1. the map
def check_map():
    bad = {"version": 1, "tables": {"salesorder": {**MAP_JSON("salesorder"), "firebird_table": "SY_USER"}}}
    for name, doc in {"SY_USER": bad,
                      "REGUSER": {"version": 1, "tables": {"customer": {**MAP_JSON("customer"), "firebird_table": "REGUSER"}}},
                      "SY_ prefix": {"version": 1, "tables": {"agent": {**MAP_JSON("agent"), "firebird_table": "SY_LOG"}}},
                      "lines unmapped": {"version": 1, "tables": {"salesorder": MAP_JSON("salesorder")}}}.items():
        p = os.path.join(tempfile.mkdtemp(), "m.json")
        json.dump(doc, open(p, "w"))
        try:
            fb_map.load_map(p, CAT)
            raise SystemExit(f"a map with {name} was accepted")
        except fb_map.MapError:
            pass
    assert not [t for t in MAP if fb_map.forbidden(MAP[t]["firebird_table"])]
    assert MAP["salesorder"]["marker"] == "LASTMODIFIED" and MAP["salesorder_sdsdocdetail"]["parent"]["column"] == "dockey"
    print("map OK: SY_USER, REGUSER, SY_ tables and a header without its lines are rejected")


def MAP_JSON(name):
    return json.load(open(os.path.join(HERE, "..", "firebird_map.json")))["tables"][name]


# ---------------------------------------------------------------- 2. full load, twice
def check_full():
    w = World()
    r = w.run("full")
    assert (r["read"], r["inserted"], r["updated"], r["unchanged"], r["deleted"]) == (5, 5, 0, 0, 0), r
    assert r["lines"] == 10 and len(w.table()) == 5 and len(w.table("salesorder_sdsdocdetail")) == 10
    h = key_rows(w.table())[3][0]
    assert h["docno"] == "ABC123" and h["_row_hash"] and "zz_extra" in h, h  # CHAR padding trimmed, new column added
    assert str(h["docamt"]) == "100.5000000000" and h["docdate"] == dt.date(2025, 6, 1) and h["cancelled"] is False
    st = json.loads(w.st.read("erp_raw/_state/salesorder.json"))
    assert st["cutoff"] == w.u - 600 and st["last_full"].startswith("2026-01-01T12:00:00"), st
    writes = w.st.parquet_writes
    r2 = w.run("full")  # again: nothing to do
    assert (r2["inserted"], r2["updated"], r2["unchanged"]) == (0, 0, 5), r2
    assert w.st.parquet_writes == writes, "a full load that found nothing rewrote files"
    assert w.open == 0 and w.begun == w.rolled > 0
    assert not [s for s in w.sql if re.search(r"\b(INSERT|UPDATE|DELETE)\b", s)]
    print("full load OK: 5 headers + 10 lines; second run 0 inserted, 0 updated, no file rewritten; Firebird closed each time")
    return w


# ---------------------------------------------------------------- 3. incremental
def check_incremental(w):
    t1 = w.run("incremental")  # nothing changed: nothing read in the window, nothing rewritten
    writes = w.st.parquet_writes
    assert t1["read"] == 0 and w.st.parquet_writes == writes
    state_after_idle = json.loads(w.st.read("erp_raw/_state/salesorder.json"))
    assert state_after_idle["cutoff"] == w.u, "the cutoff must advance even when nothing changed"
    # ABC123: line qty 70 -> 80, header marker moves
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE SL_SODTL SET QTY='80' WHERE DTLKEY=31")
    w.db.execute("UPDATE SL_SO SET LASTMODIFIED=?, UPDATECOUNT=2 WHERE DOCKEY=3", (w.marker(w.now) - 100,))
    r = w.run("incremental")
    assert (r["read"], r["updated"], r["inserted"]) == (1, 1, 0), r
    heads, lines = key_rows(w.table()), key_rows(w.table("salesorder_sdsdocdetail"), "dockey")
    assert len(heads[3]) == 1 and len(w.table()) == 5, "one header row for ABC123, no duplicates"
    assert sorted(str(x["qty"])[:2] for x in lines[3]) == ["5.", "80"] and len(lines[3]) == 2
    assert len(w.table("salesorder_sdsdocdetail")) == 10 and all(len(lines[k]) == 2 for k in (1, 2, 4, 5))
    # a line edited with the header's marker untouched is found by the re-check of recent documents
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE SL_SO SET DOCDATE=? WHERE DOCKEY=2", (w.now.date().isoformat(),))
    w.db.execute("UPDATE SL_SODTL SET QTY='9' WHERE DTLKEY=21")
    assert w.run("incremental", recheckDays=0)["updated"] == 0  # without the re-check it stays unseen ...
    r = w.run("incremental", recheckDays=1)
    assert r["updated"] == 1, r  # ... with it, order 2 is re-read and its changed hash picks the line up
    assert any(str(x["qty"]).startswith("9.") for x in key_rows(w.table("salesorder_sdsdocdetail"), "dockey")[2])
    print("incremental OK: ABC123 line 70->80 gives one header row and the new line set; line-only edit found by re-check")


# ---------------------------------------------------------------- 4. tied markers across a page boundary
def check_ties(w):
    w.now += dt.timedelta(minutes=5)
    m = w.marker(w.now) - 50
    for k in (6, 7, 8, 9, 10):  # five new orders with the SAME marker, page size 2: the ties span three pages
        w.db.execute("INSERT INTO SL_SO VALUES (?,?,?,?,?,?,?,?)", (k, f"SO-{k}", "2026-01-01", "1", 1, m, 0, "x"))
    r = w.run("incremental")
    assert r["inserted"] == 5, r
    assert sorted(x["dockey"] for x in w.table()) == list(range(1, 11))
    pages = [s for s in w.sql if "LASTMODIFIED >" in s]
    assert pages, "the window query never used its cursor"
    print("tied markers OK: 5 rows with one marker over 3 pages, none skipped")


# ---------------------------------------------------------------- 5. failed merge keeps the cutoff
def check_failed_merge():
    w = World()
    w.run("full")
    before = w.st.read("erp_raw/_state/salesorder.json")
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE SL_SO SET DOCNO='CHANGED', LASTMODIFIED=? WHERE DOCKEY=1", (w.marker(w.now) - 10,))
    real = es.merge
    es.merge = lambda *a, **k: (_ for _ in ()).throw(OSError("azure went away"))
    try:
        w.run("incremental")
        raise SystemExit("the failed merge was not raised")
    except OSError:
        pass
    finally:
        es.merge = real
    assert w.st.read("erp_raw/_state/salesorder.json") == before, "the state moved although the merge failed"
    assert not w.st.exists("erp_raw/_staging/salesorder/RUNNING"), "the lock was not released"
    r = w.run("incremental")  # the staged chunk is picked up again; nothing is lost
    assert [x["docno"] for x in key_rows(w.table())[1]] == ["CHANGED"], r
    # a state somebody else changed: this run stops and keeps theirs
    path = "erp_raw/_state/salesorder.json"
    _, etag = w.st.read_etag(path)
    w.st.write(path, b'{"cutoff": 1}')
    try:
        fs.save_state(w.st, path, {"cutoff": 2}, etag)
        raise SystemExit("a stale ETag was accepted")
    except fs.StateConflict:
        pass
    print("failed merge OK: state and cutoff untouched, lock released, next run completes; stale ETag refused")


# ---------------------------------------------------------------- 6. deletes and the guard, reconcile, locks
def check_deletes_and_locks():
    w = World()
    w.run("full")
    w.db.execute("DELETE FROM SL_SO WHERE DOCKEY=4")
    w.db.execute("DELETE FROM SL_SODTL WHERE DOCKEY=4")
    r = w.run("reconcile", deleteGuardPct=90)  # 4 of 5 is below 90%: skipped, with a warning
    assert r["deleted"] == 0 and r["warnings"] and len(w.table()) == 5, r
    r = w.run("reconcile", deleteGuardPct=50)
    assert r["deleted"] == 1 and sorted(x["dockey"] for x in w.table()) == [1, 2, 3, 5], r
    assert 4 not in key_rows(w.table("salesorder_sdsdocdetail"), "dockey"), "the lines of a deleted header stay"
    w.db.execute("DELETE FROM SL_SO WHERE DOCKEY IN (1,2,3,5)")  # an incremental never deletes
    assert w.run("incremental")["deleted"] == 0 and len(w.table()) == 4
    es.take_lock(w.st, w.ecfg, "salesorder")  # another run is working: skipped, not failed
    assert w.run("incremental") is None
    try:
        World().run("incremental")
        raise SystemExit("an incremental ran before any full load")
    except fb_source.Stop:
        pass
    print("deletes OK: guard skips, reconcile deletes with lines, incremental never deletes, locked table skipped")


# ---------------------------------------------------------------- 7. safeguards, hash, config
def check_safeguards():
    for u in ("SYSDBA", "admin", "PUBLIC", "RDB$ADMIN", "bad name"):
        try:
            fb_source.Source({**World().cfg, "readerUser": u})
            raise SystemExit(f"login {u} accepted")
        except fb_source.Stop:
            pass
    good = ("READER", "NONE", "TRUE", DB.lower(), "TCPv4", "TRUE")
    fb_source.validate_connection(good, "READER", DB)  # the path compares as Windows does
    for i, v in ((1, "RDB$ADMIN"), (2, "FALSE"), (3, r"C:\other.fdb"), (4, "XNET"), (5, "FALSE")):
        row = list(good)
        row[i] = v
        try:
            fb_source.validate_connection(tuple(row), "READER", DB)
            raise SystemExit(f"a connection with {v} was accepted")
        except fb_source.Stop:
            pass
    w = World()
    w.check = ("READER", "NONE", "FALSE", DB, "TCPv4", "TRUE")
    try:
        w.run("full")
        raise SystemExit("a read-write connection was used")
    except fb_source.Stop:
        pass
    assert w.open == 0 and w.rolled == w.begun, "the connection was left open after a refused check"
    a = {"dockey": 1, "docno": "A", "docamt": "70", "qty": "1.0"}
    b = {"qty": 1, "docamt": "70.0000000000", "docno": "A  ", "dockey": "1"}
    cols = [{"name": n, "type": t} for n, t in (("dockey", "BIGINT"), ("docno", "STRING"), ("docamt", "DECIMAL(38,10)"), ("qty", "DECIMAL(38,10)"))]
    ra, rb = fs.typed_row(a, cols, 0, {}), fs.typed_row(b, cols, 0, {})
    assert fs.row_hash(ra, {"l": [ra, rb]}) == fs.row_hash(rb, {"l": [rb, ra]}), "equal data must hash equal, in any order"
    assert fs.row_hash(ra, {}) != fs.row_hash({**ra, "docamt": ra["docamt"] + 1}, {})
    try:
        fs.marker_scale({})
        raise SystemExit("ran without marker_epoch_tz")
    except SystemExit as e:
        assert "marker_epoch_tz" in str(e)
    cols = fb_map.report_one(MAP["salesorder"], ["DOCKEY", "DOCNO", "LASTMODIFIED", "ZZ_NEW"])
    assert "dockey" not in cols["missing"] and "docno" not in cols["missing"] and cols["extra"] == ["zz_new"]
    assert fb_map.gate(MAP, {"salesorder": cols}, ["salesorder"], set()) and not fb_map.gate(
        {"salesorder": {**MAP["salesorder"], "verify": False}}, {"salesorder": cols}, ["salesorder"], {"salesorder"})
    print("safeguards OK: admin logins, wrong db/role/read-write/unencrypted refused; hash order-free; report and gate work")


def check_command():
    """The command layer: the full-load gate, --accept-missing, and ALL leaving out tables with no full load."""
    import argparse

    w = World()
    w.db.execute("CREATE TABLE WHTAX (AUTOKEY INTEGER, LASTMODIFIED INTEGER)")  # a VERIFY table
    ns = lambda c, **k: argparse.Namespace(command=c, tables=k.get("tables", "salesorder"), accept_missing=k.get("accept", ""))
    assert fs.command(ns("full"), w.cfg, CAT, MAP, w.src, w.st) == 2, "a full load started with unaccepted missing columns"
    assert not w.st.exists("erp_raw/salesorder.parquet")
    assert fs.command(ns("full", accept="salesorder"), w.cfg, CAT, MAP, w.src, w.st) == 0  # accepts its lines too
    assert len(w.table()) == 5
    assert fs.command(ns("incremental", tables="ALL"), w.cfg, CAT, MAP, w.src, w.st) == 0  # the other 40+ tables: no state, left out
    assert fs.command(ns("full", tables="whtax"), w.cfg, CAT, MAP, w.src, w.st) == 2, "a VERIFY table was loaded"
    try:
        fs.command(ns("full", tables="stockitem"), w.cfg, CAT, MAP, w.src, w.st)
        raise SystemExit("an unmapped table was accepted")
    except SystemExit as e:
        assert "Not in the map" in str(e)
    print("commands OK: full refused until missing columns are accepted, VERIFY tables refused, ALL skips tables without a full load")


def check_one_writer():
    """erp_sync.py and the web form refuse a table filled from Firebird, by whatever path the settings arrive.
    No Azure or ERP access happens: they stop before it."""
    import app
    import customer

    assert customer.firebird_tables(es.SETTINGS) == []
    customer.CUSTOMERS["ninamaju"]["firebird_tables"] = ["salesorder"]
    try:
        form = app.clean("erp_sync", {"mode": "sync", "modules": "salesorder,customer", "tasks": 1})  # the form's own path
        assert "firebird_tables" not in form, "the list must not be a form setting"
        try:
            es.main(form)
            raise SystemExit("erp_sync synced a table that firebird-sync fills")
        except SystemExit as e:
            assert "salesorder" in str(e) and "Firebird" in str(e), e
        assert "salesorder" not in app.tables("ALL") and "customer" in app.tables("ALL")
        try:
            app.tables("salesorder")
            raise SystemExit("the web form accepted a Firebird table")
        except ValueError as e:
            assert "Firebird" in str(e)
        other = {**es.SETTINGS, "base_path": "somewhere_else"}  # a different folder is not affected
        assert customer.firebird_tables(other) == []
    finally:
        customer.CUSTOMERS["ninamaju"]["firebird_tables"] = []
    print("one writer OK: the form's single-task path, erp_sync and ALL all respect customer.py's list")


def check_no_marker_incremental():
    """A table without a marker is read in full on every incremental tick, but only reconcile may delete."""
    w = World()
    t = fs.Table("area", CAT, MAP, w.cfg)
    assert t.head["marker"] is None
    w.db.execute("CREATE TABLE AREA (CODE TEXT, DESCRIPTION TEXT)")
    w.db.executemany("INSERT INTO AREA VALUES (?,?)", [("A1", "one"), ("A2", "two"), ("A3", "three")])
    run = lambda m, **c: fs.run_table(m, t, w.src, w.st, {**w.cfg, **c}, w.ecfg)
    run("full")
    w.db.execute("DELETE FROM AREA WHERE CODE='A2'")
    w.db.execute("UPDATE AREA SET DESCRIPTION='uno' WHERE CODE='A1'")
    r = run("incremental", deleteGuardPct=10)
    rows = {x["code"]: x["description"] for x in es.read_parquet(w.st, "erp_raw/area.parquet").to_pylist()}
    assert r["updated"] == 1 and r["deleted"] == 0 and rows == {"A1": "uno", "A2": "two", "A3": "three"}, (r, rows)
    last_full = json.loads(w.st.read("erp_raw/_state/area.json"))["last_full"]
    assert run("reconcile", deleteGuardPct=10)["deleted"] == 1
    assert sorted(x["code"] for x in es.read_parquet(w.st, "erp_raw/area.parquet").to_pylist()) == ["A1", "A3"]
    assert json.loads(w.st.read("erp_raw/_state/area.json"))["last_full"] >= last_full
    for path in ("erp_raw", "/firebird_pilot/x", "Firebird_Pilot"):
        cfg = os.path.join(tempfile.mkdtemp(), "site.json")
        json.dump({"firebirdHost": "h", "firebirdDatabase": "d", "readerUser": "R", "storageAccount": "a",
                   "storageContainer": "c", "erpRawPath": path}, open(cfg, "w"))
        try:
            fs.load_config(cfg)
            assert path == "erp_raw", f"{path} was accepted"
        except SystemExit:
            assert path != "erp_raw"
    print("no-marker incremental OK: updates, never deletes; reconcile deletes; firebird_pilot/ refused as output")


if __name__ == "__main__":
    check_map()
    world = check_full()
    check_incremental(world)
    check_ties(world)
    check_failed_merge()
    check_deletes_and_locks()
    check_safeguards()
    check_command()
    check_no_marker_incremental()
    check_one_writer()
    print("\nfirebird-sync tests OK")
