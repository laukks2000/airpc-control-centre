"""Offline checks for firebird-sync: a fake Firebird (SQLite behind the real SQL) and a local folder for Azure.

Run:  uv run python firebird-sync/tests/test_firebird_sync.py      (no Firebird, ERP, Azure or Databricks access)
"""

import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
import changes
import fb_map
import fb_source
import firebird_sync as fs

ec = fs.ec
CAT = ec.load_catalog()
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
        elif "RDB$RELATION_FIELDS" in sql:  # the BLOB columns of a table
            self.rows = [(n,) for n in self.w.blobs.get(params[0], [])]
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
        rows = self.rows if self.rows is not None else self.c.fetchall()
        if self.w.naive_dates and self.rows is None and self.description:  # Firebird TIMESTAMPs arrive as naive datetimes
            at = [i for i, d in enumerate(self.description) if d[0] == "DOCDATE"]
            rows = [tuple(dt.datetime.fromisoformat(v) if i in at and isinstance(v, str) else v for i, v in enumerate(r)) for r in rows]
        return rows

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


class GuardedStorage(ec.LocalStorage):
    """Fails the test if anything touches Azure while a Firebird connection is open."""

    def __init__(self, root, world):
        super().__init__(root)
        for n in ("write", "read", "read_etag", "create", "replace", "exists", "list", "delete", "delete_folder"):
            setattr(self, n, self._guard(getattr(self, n)))
        self.parquet_writes = 0
        self.base_io = 0  # reads and writes of erp_raw/<table>.parquet: the 5-minute path must never make any
        self.world = world

    def _guard(self, fn):
        def run(*a, **k):
            assert not self.world.open, "Azure was used while Firebird was still open"
            if fn.__name__ == "write" and a[0].endswith(".parquet") and "/_staging/" not in a[0]:
                self.parquet_writes += 1
            if fn.__name__ in ("write", "read", "read_etag", "replace") and re.fullmatch(r"erp_raw/[^/]+\.parquet", a[0]):
                self.base_io += 1
            return fn(*a, **k)

        return run


class World:
    def __init__(self, tmap=None, **over):
        self.now = dt.datetime(2026, 1, 1, 12, 0, 0)
        self.check = ("READER", "NONE", "TRUE", DB, "TCPv4", "TRUE")
        self.open = self.begun = self.rolled = 0
        self.naive_dates = False
        self.blobs = {}  # {Firebird table: [BLOB columns]}
        self.sql = []
        self.db = sqlite3.connect(":memory:")
        self.db.executescript("""
            CREATE TABLE SL_SO (DOCKEY INTEGER, DOCNO TEXT, DOCDATE TEXT, DOCAMT TEXT, UPDATECOUNT INTEGER,
                                LASTMODIFIED INTEGER, CANCELLED INTEGER, ZZ_EXTRA TEXT);
            CREATE TABLE SL_SODTL (DTLKEY INTEGER, DOCKEY INTEGER, SEQ INTEGER, ITEMCODE TEXT, QTY TEXT,
                                   AMOUNT TEXT, TAXAMT TEXT);""")
        self.u = self.marker(self.now)
        old = dt.date(2025, 6, 1).isoformat()
        for k in range(1, 6):  # five orders; lines 10k+1, 10k+2. Order 3 is the ABC123 of the brief
            self.db.execute("INSERT INTO SL_SO VALUES (?,?,?,?,?,?,?,?)",
                            (k, "ABC123  " if k == 3 else f"SO-{k}", old, "100.5", 1, self.u - 10_000 + k, 0, "x"))
            for j in (1, 2):
                self.db.execute("INSERT INTO SL_SODTL VALUES (?,?,?,?,?,?,?)",
                                (10 * k + j, k, j, f"I{j}", "70" if (k, j) == (3, 1) else "5", "100", "6"))
        self.cfg = {**fs.DEFAULTS, "firebirdHost": "fb", "firebirdDatabase": DB, "readerUser": "reader",
                    "pageSize": 2, "recheckDays": 0, "mapPath": os.path.join(HERE, "..", "firebird_map.json"), "marker_epoch_tz": {"epoch": "1970-01-01T00:00:00", "unit": "s",
                                                                          "utcOffsetHours": 0}, **over}
        self.src = fb_source.Source(self.cfg, lambda: (FakeCon(self), None))
        self.st = GuardedStorage(tempfile.mkdtemp(), self)
        self.ecfg = {"base_path": "erp_raw"}
        self.map = tmap or MAP
        self.t = fs.Table("salesorder", CAT, self.map, self.cfg)

    def marker(self, naive):
        return int((naive - EPOCH).total_seconds())

    def run(self, mode, **cfg):
        c = {**self.cfg, **cfg}
        if mode == "full":
            return fs.run_full(self.t, self.src, self.st, c, self.ecfg)
        ((_, r),) = fs.run_changes(mode, [self.t], self.src, self.st, c, self.ecfg, say=lambda *a: None)
        if isinstance(r, Exception):
            raise r
        return r

    def table(self, name="salesorder"):
        return ec.read_parquet(self.st, f"erp_raw/{name}.parquet").to_pylist()

    def manifests(self):
        return changes.manifest_names(self.st, self.ecfg)

    def change_rows(self, table="salesorder"):
        """Every row of every committed change file of `table`, oldest manifest first."""
        out = []
        for n in self.manifests():
            for f in changes.read_manifest(self.st, self.ecfg, n)["files"]:
                if f["table"] == table and f["kind"] in ("header", "line"):
                    out += ec.read_parquet(self.st, f["path"]).to_pylist()
        return out

    def apply(self):
        """What Databricks' apply_changes leaves behind: _applied.json naming the last manifest."""
        self.st.write("erp_raw/_changes/_applied.json", json.dumps({"last": self.manifests()[-1], "tables": []}).encode())

    def compact(self, **cfg):
        res = fs.compact_tables([self.t], self.st, {**self.cfg, **cfg}, self.ecfg, say=lambda *a: None)
        if not res:
            return None  # Databricks has applied nothing: nothing may be compacted
        ((_, r),) = res
        if isinstance(r, Exception):
            raise r
        return r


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
    assert not [t for t in MAP if MAP[t]["firebird_table"] and fb_map.forbidden(MAP[t]["firebird_table"])]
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


# ---------------------------------------------------------------- 3. incremental: append only
def check_incremental(w):
    n0 = w.st.base_io
    t1 = w.run("incremental")  # nothing changed in the window: no file, no manifest, but the cutoff moves
    assert t1["read"] == 0 and not w.manifests() and t1["files"] == []
    assert json.loads(w.st.read("erp_raw/_state/salesorder.json"))["cutoff"] == w.u, "the cutoff must advance when nothing changed"
    # ABC123: line qty 70 -> 80, header marker moves
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE SL_SODTL SET QTY='80' WHERE DTLKEY=31")
    w.db.execute("UPDATE SL_SO SET LASTMODIFIED=?, UPDATECOUNT=2 WHERE DOCKEY=3", (w.marker(w.now) - 100,))
    base_before = w.st.read("erp_raw/salesorder.parquet")
    n0 = w.st.base_io
    r = w.run("incremental")
    assert (r["read"], r["upserts"]) == (1, 1), r
    assert w.st.base_io == n0, "the 5-minute run read or wrote a base file"
    assert len(w.manifests()) == 1
    m = changes.read_manifest(w.st, w.ecfg, w.manifests()[0])
    assert m["seq"] == 1 and m["prior"] is None and {f["table"] for f in m["files"]} == {"salesorder", "salesorder_sdsdocdetail"}
    for f in m["files"]:  # sizes and hashes the applier will check
        data = w.st.read(f["path"])
        assert len(data) == f["bytes"] and hashlib.sha256(data).hexdigest() == f["sha256"]
        assert ec.read_parquet(w.st, f["path"]).num_rows == f["rows"]
    heads, lines = w.change_rows(), w.change_rows("salesorder_sdsdocdetail")
    assert [(x["dockey"], x["_op"]) for x in heads] == [(3, "upsert")] and len(lines) == 2 and {x["_parent_key"] for x in lines} == {3}
    assert w.st.read("erp_raw/salesorder.parquet") == base_before, "the base file changed"
    # reconcile sees base + committed changes, so it finds nothing to do
    assert w.run("reconcile")["upserts"] == 0
    # the server's compact folds it into the base file, once Databricks has applied it
    assert w.compact() is None, "compacted a manifest Databricks has not applied"
    n0 = w.st.base_io
    w.apply()
    assert w.compact()["manifests"] == 1
    heads, lines = key_rows(w.table()), key_rows(w.table("salesorder_sdsdocdetail"), "dockey")
    assert len(heads[3]) == 1 and len(w.table()) == 5, "one header row for ABC123, no duplicates"
    assert sorted(str(x["qty"])[:2] for x in lines[3]) == ["5.", "80"] and len(w.table("salesorder_sdsdocdetail")) == 10
    assert all(len(lines[k]) == 2 for k in (1, 2, 4, 5))
    # a line edited with the header's marker untouched: the re-check finds it, and writes only rows that differ
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE SL_SO SET DOCDATE=? WHERE DOCKEY=2", (w.now.date().isoformat(),))
    w.db.execute("UPDATE SL_SODTL SET QTY='9' WHERE DTLKEY=21")
    assert w.run("incremental", recheckDays=0)["upserts"] == 0  # without the re-check it stays unseen ...
    assert w.run("incremental", recheckDays=1)["upserts"] == 1  # ... with it, order 2 is re-read (first time: not in `recent`)
    assert w.run("incremental", recheckDays=1)["upserts"] == 0, "an unchanged re-checked document was written again"
    w.db.execute("UPDATE SL_SODTL SET QTY='10' WHERE DTLKEY=21")
    assert w.run("incremental", recheckDays=1)["upserts"] == 1
    assert any(str(x["qty"]).startswith("10.") for x in w.change_rows("salesorder_sdsdocdetail"))
    assert [json.loads(w.st.read(f"erp_raw/_changes/_manifests/{n}"))["prior"] for n in w.manifests()][1:] == w.manifests()[:-1]
    print("incremental OK: change files + manifest only, base file untouched; ABC123 once after compact; re-check writes only differences")


# ---------------------------------------------------------------- 4. tied markers across a page boundary
def check_ties(w):
    w.now += dt.timedelta(minutes=5)
    m = w.marker(w.now) - 50
    for k in (6, 7, 8, 9, 10):  # five new orders with the SAME marker, page size 2: the ties span three pages
        w.db.execute("INSERT INTO SL_SO VALUES (?,?,?,?,?,?,?,?)", (k, f"SO-{k}", "2026-01-01", "1", 1, m, 0, "x"))
    r = w.run("incremental")
    assert r["upserts"] == 5, r
    last = [x["dockey"] for x in w.change_rows() if x["_run_id"] == r["manifest"].split("-", 1)[1][:-5]]
    assert sorted(last) == [6, 7, 8, 9, 10], last
    assert [s for s in w.sql if "LASTMODIFIED >" in s], "the window query never used its cursor"
    print("tied markers OK: 5 rows with one marker over 3 pages, none skipped, none twice")


# ---------------------------------------------------------------- 5. a crash before the manifest
def check_crash_before_manifest():
    w = World()
    w.run("full")
    w.run("incremental")
    before = w.st.read("erp_raw/_state/salesorder.json")
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE SL_SO SET DOCNO='CHANGED', LASTMODIFIED=? WHERE DOCKEY=1", (w.marker(w.now) - 10,))
    real = changes.commit
    changes.commit = lambda *a, **k: (_ for _ in ()).throw(OSError("azure went away"))
    try:
        w.run("incremental")
        raise SystemExit("the failed manifest was not raised")
    except OSError:
        pass
    finally:
        changes.commit = real
    orphans = w.st.list("erp_raw/_changes/salesorder")
    assert orphans and not w.manifests(), "the data file is written first and the manifest never was"
    assert w.st.read("erp_raw/_state/salesorder.json") == before, "the cutoff moved although the manifest was not written"
    assert not w.st.exists("erp_raw/_staging/salesorder/RUNNING"), "the lock was not released"
    r = w.run("incremental")  # same window again: new file + manifest; the orphan is in no manifest
    assert r["upserts"] == 1 and len(w.manifests()) == 1
    assert [x["docno"] for x in w.change_rows()] == ["CHANGED"] and len(w.st.list("erp_raw/_changes/salesorder")) == 2
    w.apply()
    w.compact()
    assert [x["docno"] for x in key_rows(w.table())[1]] == ["CHANGED"]
    # compaction also drops orphans older than the retention, and nothing younger
    old = dt.datetime.now(dt.UTC) + dt.timedelta(days=30)
    ((_, res),) = fs.compact_tables([w.t], w.st, w.cfg, w.ecfg, say=lambda *a: None, now=old)
    assert res["deleted_files"] == 4 and not w.st.list("erp_raw/_changes/salesorder") and not w.st.list("erp_raw/_changes/salesorder_sdsdocdetail"), res
    # a state somebody else changed: this run stops and keeps theirs
    path = "erp_raw/_state/salesorder.json"
    _, etag = w.st.read_etag(path)
    w.st.write(path, b'{"cutoff": 1}')
    try:
        fs.save_state(w.st, path, {"cutoff": 2}, etag)
        raise SystemExit("a stale ETag was accepted")
    except fs.StateConflict:
        pass
    print("crash OK: files without a manifest are ignored, cutoff and lock untouched, next run completes; old orphans swept")


# ---------------------------------------------------------------- 6. deletes and the guard, reconcile, locks
def check_deletes_and_locks():
    w = World()
    w.run("full")
    w.db.execute("DELETE FROM SL_SO WHERE DOCKEY=4")
    w.db.execute("DELETE FROM SL_SODTL WHERE DOCKEY=4")
    r = w.run("reconcile", deleteGuardPct=90)  # 4 of 5 is below 90%: skipped, with a warning
    assert r["deleted"] == 0 and r["warnings"] and not w.manifests(), r
    r = w.run("reconcile", deleteGuardPct=50)
    assert r["deleted"] == 1 and [(x["dockey"], x["_op"]) for x in w.change_rows()] == [(4, "delete")], r
    assert len(w.table()) == 5, "reconcile rewrote the base file"
    assert w.run("reconcile")["upserts"] == 0, "a committed delete was found again"
    w.apply()
    w.compact()
    assert sorted(x["dockey"] for x in w.table()) == [1, 2, 3, 5]
    assert 4 not in key_rows(w.table("salesorder_sdsdocdetail"), "dockey"), "the lines of a deleted header stay"
    w.db.execute("DELETE FROM SL_SO WHERE DOCKEY IN (1,2,3,5)")  # an incremental never deletes
    n = len(w.manifests())
    assert w.run("incremental")["deleted"] == 0 and len(w.manifests()) == n
    ec.take_lock(w.st, w.ecfg, "salesorder")  # another run is working: skipped, not failed
    ((_, r),) = fs.run_changes("incremental", [w.t], w.src, w.st, w.cfg, w.ecfg, say=lambda *a: None)
    assert r is None
    try:
        World().run("incremental")
        raise SystemExit("an incremental ran before any full load")
    except fb_source.Stop:
        pass
    print("deletes OK: guard skips, reconcile writes the delete, compact removes it with its lines, incremental never deletes")


# ---------------------------------------------------------------- 6b. resolve rules
def custom_map(edit):
    doc = json.load(open(os.path.join(HERE, "..", "firebird_map.json")))
    edit(doc["tables"])
    p = os.path.join(tempfile.mkdtemp(), "m.json")
    json.dump(doc, open(p, "w"))
    return fb_map.load_map(p, CAT)


def check_resolve_rules():
    def lookup_and_carry(t):
        t["salesorder"]["resolve"] = {
            **t["salesorder"]["resolve"], "note": {"carry": True},
            "description": {"lookup": {"firebird_table": "AGENT", "match": {"CODE": "agent"}, "value": "DESCRIPTION"}}}

    m = custom_map(lookup_and_carry)
    w = World(tmap=m)
    w.db.executescript("""ALTER TABLE SL_SO ADD COLUMN AGENT TEXT; CREATE TABLE AGENT (CODE TEXT, DESCRIPTION TEXT);
        INSERT INTO AGENT VALUES ('A1', 'Ann'), ('A2', 'Bob'), ('DUP', 'x'), ('DUP', 'y');""")
    for k, a in ((1, "A1"), (2, "A1  "), (3, "A2"), (4, "ZZ"), (5, "DUP")):
        w.db.execute("UPDATE SL_SO SET AGENT=? WHERE DOCKEY=?", (a, k))
    r = w.run("full")
    heads, lines = key_rows(w.table()), key_rows(w.table("salesorder_sdsdocdetail"), "dockey")
    assert [heads[k][0]["description"] for k in (1, 2, 3, 4, 5)] == ["Ann", "Ann", "Bob", None, None], "lookup: one match = value, padding ignored, none/many = NULL"
    said = " ".join(r["warnings"])
    assert "description (lookup: no match)" in said and "description (lookup: several matches)" in said, said
    assert all(str(x["amountwithtax"]) == "106.0000000000" for v in lines.values() for x in v), "derive add(amount, taxamt)"
    assert "changed" not in heads[1][0] and all(x["companyitemcode"] is None for x in lines[1]) and heads[1][0]["note"] is None
    queries = [q for q in w.sql if "FROM AGENT" in q]
    assert queries and all("AGENT WHERE CODE IN" in q for q in queries) and not [q for q in w.sql if re.search(r"SY_|REG", q)]
    # the looked-up value is in the hash: a change in the lookup table with the order's marker bumped is an upsert
    w.run("incremental")
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE AGENT SET DESCRIPTION='Anna' WHERE CODE='A1'")
    w.db.execute("UPDATE SL_SO SET LASTMODIFIED=? WHERE DOCKEY=1", (w.marker(w.now) - 10,))
    assert w.run("incremental")["upserts"] == 1 and [x["description"] for x in w.change_rows()] == ["Anna"]
    assert "note" not in w.change_rows()[0] and "companyitemcode" not in w.change_rows("salesorder_sdsdocdetail")[0], "a carry column was written"
    # the gate: a column with a rule passes, one without blocks, a carry column marked verify is only reported
    cols = [c["name"].upper() for c in CAT["salesorder"]["children"]["sdsdocdetail"]["columns"]]
    line = MAP["salesorder_sdsdocdetail"]
    rep = fb_map.report_one(line, [c for c in cols if c not in ("AMOUNTWITHTAX", "COMPANYITEMCODE")])
    assert rep["missing"] == [] and rep["resolved"] == {"amountwithtax": "derive", "changed": "const", "companyitemcode": "carry"} and rep["verify"] == ["companyitemcode"]  # amountwithtax is verified on salesorder
    assert not fb_map.gate(MAP, {"salesorder_sdsdocdetail": rep}, ["salesorder_sdsdocdetail"], set())
    bare = fb_map.report_one({**line, "resolve": {}, "unwritten": frozenset()}, [c for c in cols if c != "AMOUNTWITHTAX"])
    assert bare["missing"] == ["amountwithtax"] and fb_map.gate(MAP, {"salesorder_sdsdocdetail": bare}, ["salesorder_sdsdocdetail"], set())
    assert not fb_map.gate(MAP, {"salesorder_sdsdocdetail": bare}, ["salesorder_sdsdocdetail"], {"salesorder_sdsdocdetail"}), "--accept-missing stays an override"
    # derive: NULL in -> NULL out, coalesce, constants, no eval
    d = fb_map.derive
    from decimal import Decimal as D
    assert d({"op": "add", "args": ["a", "b"]}, {"a": D("1.5"), "b": D("2")}) == D("3.5") and d({"op": "add", "args": ["a", "b"]}, {"a": D(1), "b": None}) is None
    assert d({"op": "mul", "args": ["a", 2]}, {"a": D("1.25")}) == D("2.5") and d({"op": "sub", "args": ["a", "b"]}, {"a": D(5), "b": D(2)}) == D(3)
    assert d({"op": "coalesce", "args": ["a", "b", 0]}, {"a": None, "b": D(7)}) == D(7)
    # null_if_zero: only the result 0 becomes NULL; NULL in stays NULL
    nz = {"op": "add", "args": ["a", "b"], "null_if_zero": True}
    assert d(nz, {"a": D(0), "b": D(0)}) is None and d(nz, {"a": D(5), "b": D(-5)}) is None and d(nz, {"a": D(1), "b": D(2)}) == D(3)
    assert d(nz, {"a": None, "b": D(1)}) is None and d({"op": "add", "args": ["a", "b"]}, {"a": D(0), "b": D(0)}) == D(0), "0 stays 0 without the option"
    res = MAP["salesorder_sdsdocdetail"]["resolve"]["amountwithtax"]
    assert res["derive"].get("null_if_zero") and not res["verify"], "verified on salesorder: no verify flag"
    others = [t for t, e in MAP.items() if t != "salesorder_sdsdocdetail" and "amountwithtax" in e["resolve"]]
    done = {"salesquotation_sdsdocdetail", "purchasedebitnote_sdsdocdetail", "purchaserequest_sdsdocdetail"}  # passed compare_full: flag removed
    assert len(others) == 25 and {t for t in others if not MAP[t]["resolve"]["amountwithtax"]["verify"]} == done, "the other 22 stay to be verified (16 older + 6 new endpoints)"
    # bad rules are refused when the map loads
    bads = {"null_if_zero on a concat": {"derive": {"op": "concat", "args": ["amount", "taxamt"], "null_if_zero": True}},
            "null_if_zero not a bool": {"derive": {"op": "add", "args": ["amount", "taxamt"], "null_if_zero": "yes"}},
            "eval op": {"derive": {"op": "eval", "args": ["a", "b"]}}, "unknown arg": {"derive": {"op": "add", "args": ["amount", "no_such"]}},
            "two kinds": {"drop": True, "carry": True}, "drop false": {"drop": False},
            "lookup of REG*": {"lookup": {"firebird_table": "REGSTUFF", "match": {"CODE": "agent"}, "value": "X"}},
            "lookup of SY_*": {"lookup": {"firebird_table": "SY_ANY", "match": {"CODE": "agent"}, "value": "X"}},
            "lookup, odd name": {"lookup": {"firebird_table": "A; DROP", "match": {"CODE": "agent"}, "value": "X"}},
            "lookup match unknown": {"lookup": {"firebird_table": "AGENT", "match": {"CODE": "nope"}, "value": "X"}},
            "derive of a ruled column": {"derive": {"op": "add", "args": ["changed", "amount"]}}}
    for why, rule in bads.items():
        try:
            custom_map(lambda t, rule=rule: t["salesorder_sdsdocdetail"]["resolve"].update({"qty": rule}))
            raise SystemExit(f"{why} was accepted")
        except fb_map.MapError:
            pass
    for col in ("dtlkey", "dockey", "_synced_at"):  # key, parent and meta columns cannot be ruled
        try:
            custom_map(lambda t, col=col: t["salesorder_sdsdocdetail"]["resolve"].update({col: {"drop": True}}))
            raise SystemExit(f"a rule on {col} was accepted")
        except fb_map.MapError:
            pass
    print("resolve OK: lookup (padding, none/many = NULL), derive, drop, carry; the gate; bad rules refused at load")


# ---------------------------------------------------------------- 6c. carry columns survive compaction; manifests
def put_values(w, table, col, fn):
    """Set `col` of every row of a base file, as an earlier API load would have."""
    t = ec.read_parquet(w.st, f"erp_raw/{table}.parquet")
    rows = t.to_pylist()
    for r in rows:
        r[col] = fn(r)
    ec.write_parquet(w.st, f"erp_raw/{table}.parquet", __import__("pyarrow").Table.from_pylist(rows, schema=t.schema))


def check_carry_and_compact():
    w = World(tmap=custom_map(lambda t: t["salesorder"]["resolve"].update({"note": {"carry": True}})))
    w.run("full")
    w.run("incremental")
    put_values(w, "salesorder", "note", lambda r: f"N{r['dockey']}")  # the values the API once put there
    put_values(w, "salesorder_sdsdocdetail", "companyitemcode", lambda r: f"C{r['dtlkey']}")
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE SL_SODTL SET QTY='80' WHERE DTLKEY=31")
    w.db.execute("UPDATE SL_SO SET DOCNO='ABC124', LASTMODIFIED=? WHERE DOCKEY=3", (w.marker(w.now) - 100,))
    w.run("incremental")
    w.apply()
    w.compact()
    h = key_rows(w.table())
    assert h[3][0]["docno"] == "ABC124" and h[3][0]["note"] == "N3", "a carry column was lost by compaction"
    assert all(h[k][0]["note"] == f"N{k}" for k in (1, 2, 4, 5))
    ls = key_rows(w.table("salesorder_sdsdocdetail"), "dockey")
    assert sorted((x["dtlkey"], x["companyitemcode"]) for x in ls[3]) == [(31, "C31"), (32, "C32")], "line carry values must follow dtlkey"
    assert sorted(str(x["qty"])[:2] for x in ls[3]) == ["5.", "80"]
    print("compact OK: the edited order and its lines are replaced once; carry columns keep their stored values (header and by dtlkey)")


def check_manifests():
    st = ec.LocalStorage(tempfile.mkdtemp())
    ecfg = {"base_path": "erp_raw"}
    f = [{"table": "t", "path": "p", "kind": "header"}]
    a = changes.commit(st, ecfg, "r1", f, {})
    b = changes.commit(st, ecfg, "r2", f, {})
    assert (changes.seq_of(a), changes.seq_of(b)) == (1, 2) and changes.read_manifest(st, ecfg, b)["prior"] == a
    # a second run cannot take the number a first one is using: it waits, then gives up without writing
    st.create("erp_raw/_changes/_manifests/COMMIT", json.dumps({"run_id": "someone else", "since": dt.datetime.now(dt.UTC).isoformat()}).encode())
    try:
        changes.commit(st, ecfg, "r3", f, {}, wait=2, sleep=lambda s: None)
        raise SystemExit("a manifest was written while another run held the commit lock")
    except changes.CommitBusy:
        pass
    assert len(changes.manifest_names(st, ecfg)) == 2
    old = (dt.datetime.now(dt.UTC) - dt.timedelta(hours=1)).isoformat()  # a dead run's lock is replaced
    st.write("erp_raw/_changes/_manifests/COMMIT", json.dumps({"run_id": "dead", "since": old}).encode())
    c = changes.commit(st, ecfg, "r3", f, {}, wait=2, sleep=lambda s: None)
    assert changes.seq_of(c) == 3 and not st.exists("erp_raw/_changes/_manifests/COMMIT")
    arrow = ec.to_arrow([{"k": 1}], [{"name": "k", "type": "BIGINT"}], [], "x")
    changes.write_data(st, ecfg, "t", "r1", arrow)
    try:
        changes.write_data(st, ecfg, "t", "r1", arrow)
        raise SystemExit("a change file was overwritten")
    except FileExistsError:
        pass
    # one run, two tables: ONE manifest holds both; a table that fails is left out and keeps its cutoff
    w = World()
    w.db.executescript("""CREATE TABLE SL_DO AS SELECT * FROM SL_SO; CREATE TABLE SL_DODTL AS SELECT * FROM SL_SODTL;""")
    d = fs.Table("deliveryorder", CAT, MAP, w.cfg)
    for t in (w.t, d):
        fs.run_full(t, w.src, w.st, w.cfg, w.ecfg)
        fs.run_changes("incremental", [t], w.src, w.st, w.cfg, w.ecfg, say=lambda *a: None)
    w.now += dt.timedelta(minutes=5)
    for tb in ("SL_SO", "SL_DO"):
        w.db.execute(f"UPDATE {tb} SET DOCNO='NEW', LASTMODIFIED=? WHERE DOCKEY=1", (w.marker(w.now) - 10,))
    res = fs.run_changes("incremental", [w.t, d], w.src, w.st, w.cfg, w.ecfg, say=lambda *a: None)
    assert all(not isinstance(r, Exception) for _, r in res) and len(w.manifests()) == 1
    m = changes.read_manifest(w.st, w.ecfg, w.manifests()[0])
    assert {f["table"] for f in m["files"]} == {"salesorder", "salesorder_sdsdocdetail", "deliveryorder", "deliveryorder_sdsdocdetail"}
    w.now += dt.timedelta(minutes=5)
    for tb in ("SL_SO", "SL_DO"):
        w.db.execute(f"UPDATE {tb} SET DOCNO='NEWER', LASTMODIFIED=? WHERE DOCKEY=1", (w.marker(w.now) - 10,))
    w.db.execute("DROP TABLE SL_DODTL")  # deliveryorder cannot read its lines now
    before = json.loads(w.st.read("erp_raw/_state/deliveryorder.json"))
    res = dict((t.name, r) for t, r in fs.run_changes("incremental", [w.t, d], w.src, w.st, w.cfg, w.ecfg, say=lambda *a: None))
    assert isinstance(res["deliveryorder"], Exception) and isinstance(res["salesorder"], dict) and len(w.manifests()) == 2
    assert {f["table"] for f in changes.read_manifest(w.st, w.ecfg, w.manifests()[1])["files"]} == {"salesorder", "salesorder_sdsdocdetail"}
    assert json.loads(w.st.read("erp_raw/_state/deliveryorder.json")) == before
    print("manifests OK: numbered one at a time with a prior pointer, stale lock replaced, one manifest per run, failed table left out")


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
    ns = lambda c, **k: argparse.Namespace(command=c, tables=k.get("tables", "salesorder"), accept_missing=k.get("accept", ""), keep_dropped=k.get("keep", False), allow_verify=k.get("allow", False))
    assert fs.command(ns("full"), w.cfg, CAT, MAP, w.src, w.st) == 2, "a full load started with unaccepted missing columns"
    assert not w.st.exists("erp_raw/salesorder.parquet")
    assert fs.command(ns("full", accept="salesorder"), w.cfg, CAT, MAP, w.src, w.st) == 0  # accepts its lines too
    assert len(w.table()) == 5
    assert fs.command(ns("incremental", tables="ALL"), w.cfg, CAT, MAP, w.src, w.st) == 0  # the other 40+ tables: no state, left out
    assert fs.command(ns("compact", tables="ALL"), w.cfg, CAT, MAP, w.src, w.st) == 0  # nothing applied yet: nothing to do
    assert fs.command(ns("full", tables="whtax"), w.cfg, CAT, MAP, w.src, w.st) == 2, "a VERIFY table was loaded"
    # --allow-verify: only into a scratch folder; erp_raw refuses (any spelling), before anything is read; other commands refuse
    import contextlib
    import io
    w.db.execute("INSERT INTO WHTAX VALUES (1, 5)")

    def go(cfg, **k):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = fs.command(ns("full", tables="whtax", accept="whtax", **k), cfg, CAT, MAP, w.src, w.st)
        return code, out.getvalue()

    for path in ("erp_raw", "erp_raw/", "ERP_RAW"):
        code, out = go({**w.cfg, "erpRawPath": path}, allow=True)
        assert code == 2 and "verify tables load into a scratch folder only; promote after compare_full PASS and after removing the flag" in out, (path, out)
    assert not w.st.exists("erp_raw/whtax.parquet")
    code, out = go({**w.cfg, "erpRawPath": "erp_raw_scratch"})
    assert code == 2 and "marked verify in the map" in out and not w.st.exists("erp_raw_scratch/whtax.parquet"), "without the flag nothing changed"
    code, out = go({**w.cfg, "erpRawPath": "erp_raw_scratch"}, allow=True)
    assert code == 0 and "--allow-verify: into erp_raw_scratch" in out and "whtax (table)" in out, out
    assert w.st.exists("erp_raw_scratch/whtax.parquet") and not w.st.exists("erp_raw/whtax.parquet")
    inc = argparse.Namespace(command="incremental", tables="whtax", accept_missing="", keep_dropped=False, allow_verify=True)
    assert fs.command(inc, {**w.cfg, "erpRawPath": "erp_raw_scratch"}, CAT, MAP, w.src, w.st) == 2, "--allow-verify is for full only"
    try:
        fs.command(ns("full", tables="customercreditnote"), w.cfg, CAT, MAP, w.src, w.st)
        raise SystemExit("an unmapped table was accepted")
    except SystemExit as e:
        assert "Not in the map" in str(e)
    print("commands OK: full refused until missing columns are accepted, VERIFY tables refused (loaded with --allow-verify into a scratch folder only), ALL skips tables without a full load")


def check_naive_aware():
    """Firebird's datetimes are naive (server-local); marker_epoch_tz may be written with or without a zone. Both must work."""
    def load(epoch, **over):
        w = World(marker_epoch_tz={"epoch": epoch, "unit": "s", "utcOffsetHours": 8}, timestampUtcOffsetHours=8, **over)
        w.naive_dates = True
        r = w.run("full")
        assert not r["warnings"], r["warnings"]
        return w, fs.read_state(w.st, fs.state_path(w.ecfg, w.t))[0]

    runs = {e: load(e) for e in ("1970-01-01T00:00:00Z", "1970-01-01T00:00:00", "1970-01-01T08:00:00+08:00")}
    w, state = runs["1970-01-01T00:00:00Z"]
    want = int((w.now - dt.timedelta(hours=8) - EPOCH).total_seconds()) - 600
    assert all(s["cutoff"] == want for _, s in runs.values()), [s["cutoff"] for _, s in runs.values()]
    assert state["last_full"] == "2026-01-01T04:00:00Z", state["last_full"]  # the server clock 12:00 is 04:00 UTC: format unchanged
    rows = [sorted((x["dockey"], str(x["docdate"]), x["_row_hash"]) for x in v[0].table()) for v in runs.values()]
    assert rows[0] == rows[1] == rows[2] and all(r[1] == "2025-06-01" for r in rows[0]), "a DATE must not move a day with the offset"
    # the cutoff survives save/load and drives the next incremental
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE SL_SO SET LASTMODIFIED=? WHERE DOCKEY=2", (want + 100,))
    assert w.run("incremental")["upserts"] == 1
    # typed_value: naive = server-local, aware = converted; the API's string format; a DATE keeps its calendar day
    off = 8.0
    naive, aware = dt.datetime(2026, 1, 1, 12, 0, 0), dt.datetime(2026, 1, 1, 4, 0, 0, tzinfo=dt.UTC)
    assert fs.typed_value(naive, "STRING", off) == fs.typed_value(aware, "STRING", off) == "2026-01-01T04:00:00.000Z"
    assert fs.typed_value(naive, "TIMESTAMP", off) == fs.typed_value(aware, "TIMESTAMP", off) == aware
    assert fs.typed_value(dt.datetime(2025, 6, 1), "DATE", off) == dt.date(2025, 6, 1) == fs.typed_value(dt.date(2025, 6, 1), "DATE", off)
    assert fs.to_utc(naive, 8) == fs.to_utc(aware, 8) == aware
    # a failing table prints a traceback, no row values, and the exit code stays 1
    import contextlib
    import io
    w3, real = World(), fs.sync_full
    fs.sync_full = lambda *x: (_ for _ in ()).throw(TypeError("boom"))  # any bug inside a table's run
    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out):
            code = fs.command(argparse_ns("full", accept="salesorder"), w3.cfg, CAT, MAP, w3.src, w3.st)
    finally:
        fs.sync_full = real
    text = out.getvalue()
    assert code == 1 and "FAILED: TypeError: boom" in text and "traceback (no values)" in text and 'File "' in text and "ABC123" not in text, text
    print("naive/aware OK: epoch with or without a zone, naive and aware datetimes, DATE keeps its day, cutoff round-trips, traceback printed")


def check_fidelity():
    """Trailing spaces are CHAR padding; a trailing tab or newline is data. BLOBs are the raw bytes, base64, NUL included."""
    import base64

    w = World()
    w.db.executescript("""ALTER TABLE SL_SO ADD COLUMN DOCNOEX TEXT; ALTER TABLE SL_SO ADD COLUMN ADDRESS4 TEXT;
        ALTER TABLE SL_SO ADD COLUMN ADDRESS3 TEXT; ALTER TABLE SL_SODTL ADD COLUMN DESCRIPTION3 BLOB;""")
    w.blobs = {"SL_SODTL": ["DESCRIPTION3"]}
    rtf = b"{\\rtf1\\ansi hi\r\n}\r\n\x00"
    for k, (a, b, c) in {1: ("58587\t", "TEL: 1\n", "pad   "), 2: ("x \t ", "a\n  ", "  lead")}.items():
        w.db.execute("UPDATE SL_SO SET DOCNOEX=?, ADDRESS4=?, ADDRESS3=? WHERE DOCKEY=?", (a, b, c, k))
    w.db.execute("UPDATE SL_SODTL SET DESCRIPTION3=? WHERE DTLKEY=11", (rtf,))  # 12 stays NULL
    w.db.execute("UPDATE SL_SODTL SET AMOUNT='0', TAXAMT='0' WHERE DTLKEY=12")  # an empty line: the API has NULL, not 0
    w.run("full")
    heads = {x["dockey"]: x for x in w.table()}
    assert (heads[1]["docnoex"], heads[1]["address4"], heads[1]["address3"]) == ("58587\t", "TEL: 1\n", "pad"), heads[1]
    assert (heads[2]["docnoex"], heads[2]["address4"], heads[2]["address3"]) == ("x \t", "a\n", "  lead"), "only trailing SPACES go"
    lines = {x["dtlkey"]: x for x in w.table("salesorder_sdsdocdetail")}
    assert lines[11]["description3"] == base64.b64encode(rtf).decode() == "e1xydGYxXGFuc2kgaGkNCn0NCgA=", lines[11]["description3"]
    assert base64.b64decode(lines[11]["description3"]) == rtf and rtf.endswith(b"\x00"), "the trailing NUL must survive"
    assert lines[12]["description3"] is None, "a NULL blob stays NULL"
    assert str(lines[11]["amountwithtax"]) == "106.0000000000" and lines[12]["amountwithtax"] is None, "null_if_zero: 0 -> NULL, 106 stays"
    # the hash sees the same values: nothing changed -> unchanged; a trailing tab added -> one update
    assert w.run("full")["unchanged"] == 5
    w.db.execute("UPDATE SL_SO SET DOCNOEX='58587' WHERE DOCKEY=1")
    assert w.run("full")["updated"] == 1
    w.db.execute("UPDATE SL_SODTL SET DESCRIPTION3=? WHERE DTLKEY=11", (rtf[:-1],))  # the NUL dropped
    assert w.run("full")["updated"] == 1 and key_rows(w.table("salesorder_sdsdocdetail"), "dtlkey")[11][0]["description3"] != lines[11]["description3"]
    # a driver that returns a text BLOB as text (or a stream): back to its bytes; a plain CHAR is not touched
    class Cur:
        description = [("A", 0, 0, 0, 0, 0, 0), ("B", 0, 0, 0, 0, 0, 0), ("C", 0, 0, 0, 0, 0, 0)]
        def execute(self, sql, params=()): pass
        def fetchall(self): return [(type("S", (), {"read": lambda s: "txt\x00"})(), "chars  ", None)]
    s = fb_source.Session(Cur())
    s._blobs["T"] = {"a", "c"}
    (row,) = s._rows({"firebird_table": "T", "renames": {}, "drop": [], "unwritten": frozenset(), "hidden": frozenset()}, "SELECT")
    assert row == {"a": b"txt\x00", "b": "chars  ", "c": None} and isinstance(row["a"], fb_source.RawBlob)
    # --map-report lists the BLOB columns per table
    reps = fs.reports_for(w.src, MAP, ["salesorder"], CAT)
    assert reps["salesorder_sdsdocdetail"]["blobs"] == ["description3"] and reps["salesorder"]["blobs"] == []
    assert "description3" in fb_map.format_report("salesorder_sdsdocdetail", MAP["salesorder_sdsdocdetail"], reps["salesorder_sdsdocdetail"])
    print("fidelity OK: trailing tab/newline kept, only spaces stripped; BLOB = base64 of the raw bytes with its NUL, NULL stays NULL; reported")


def argparse_ns(command, **k):
    import argparse

    return argparse.Namespace(command=command, tables=k.get("tables", "salesorder"), accept_missing=k.get("accept", ""), keep_dropped=False)


def check_no_marker_incremental():
    """A table without a marker is not read every 5 minutes: the nightly reconcile covers it, and only it may delete."""
    w = World()
    t = fs.Table("area", CAT, MAP, w.cfg)
    assert t.head["marker"] is None
    w.db.execute("CREATE TABLE AREA (CODE TEXT, DESCRIPTION TEXT)")
    w.db.executemany("INSERT INTO AREA VALUES (?,?)", [("A1", "one"), ("A2", "two"), ("A3", "three")])
    full = lambda: fs.run_full(t, w.src, w.st, w.cfg, w.ecfg)
    chg = lambda m, **c: fs.run_changes(m, [t], w.src, w.st, {**w.cfg, **c}, w.ecfg, say=lambda *a: None)
    full()
    w.db.execute("DELETE FROM AREA WHERE CODE='A2'")
    w.db.execute("UPDATE AREA SET DESCRIPTION='uno' WHERE CODE='A1'")
    opened = w.begun
    assert chg("incremental", deleteGuardPct=10) == [] and w.begun == opened, "a no-marker table was read by the 5-minute run"
    ((_, r),) = chg("reconcile", deleteGuardPct=10)
    assert (r["upserts"], r["deleted"]) == (1, 1), r
    w.t = t
    w.apply()
    w.compact()
    rows = {x["code"]: x["description"] for x in w.table("area")}
    assert rows == {"A1": "uno", "A3": "three"}, rows
    for path in ("erp_raw", "/firebird_pilot/x", "Firebird_Pilot"):
        cfg = os.path.join(tempfile.mkdtemp(), "site.json")
        json.dump({"firebirdHost": "h", "firebirdDatabase": "d", "readerUser": "R", "storageAccount": "a",
                   "storageContainer": "c", "erpRawPath": path}, open(cfg, "w"))
        try:
            fs.load_config(cfg)
            assert path == "erp_raw", f"{path} was accepted"
        except SystemExit:
            assert path != "erp_raw"
    print("no-marker OK: left to reconcile; reconcile writes the update and the delete; firebird_pilot/ refused as output")


if __name__ == "__main__":
    check_map()
    world = check_full()
    check_incremental(world)
    check_ties(world)
    check_crash_before_manifest()
    check_resolve_rules()
    check_carry_and_compact()
    check_manifests()
    check_deletes_and_locks()
    check_safeguards()
    check_command()
    check_naive_aware()
    check_fidelity()
    check_no_marker_incremental()
    print("\nfirebird-sync tests OK")
