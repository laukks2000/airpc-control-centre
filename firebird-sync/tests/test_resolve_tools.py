"""Offline checks for the resolve rules added with verify_rules.py and compare_full.py: a dropped Firebird-only column
that a derive reads, concat, the gate, carry/api values kept by a full load, the verifier and the 1:1 comparison.

Run:  uv run python firebird-sync/tests/test_resolve_tools.py      (no Firebird, ERP, Azure or Databricks access)
"""

import argparse
import base64
import csv
import decimal
import json
import datetime as dt
import os
import sys
import tempfile
from decimal import Decimal as D

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import pyarrow as pa
import test_firebird_sync as T  # the fake Firebird and the harness

import compare_full
import fb_map
import fb_source
import firebird_sync as fs
import verify_rules

ec, CAT, MAP, HERE = T.ec, T.CAT, T.MAP, T.HERE
MAP_PATH = os.path.join(HERE, "..", "firebird_map.json")


def add_column(w, table, col, fn):
    """Put a string column into a base file, as an earlier API load would have (carry and api columns live there)."""
    t = ec.read_parquet(w.st, f"erp_raw/{table}.parquet")
    vals = [fn(r) for r in t.to_pylist()]
    if col in t.column_names:
        t = t.drop_columns([col])
    ec.write_parquet(w.st, f"erp_raw/{table}.parquet", t.append_column(col, pa.array(vals, type=pa.string())))


# ---------------------------------------------------------------- 1. a Firebird-only column: dropped, still readable by a derive
def check_drop_and_concat():
    def edit(t):
        t["salesorder"]["drop"] = ["ZZ_EXTRA"]
        t["salesorder"]["resolve"]["shipper"] = {"derive": {"op": "concat", "args": ["docno", "zz_extra"], "sep": "|"}, "verify": True}

    m = T.custom_map(edit)
    assert m["salesorder"]["hidden"] == {"zz_extra"}
    w = T.World(tmap=m)
    w.db.execute("UPDATE SL_SO SET ZZ_EXTRA=NULL WHERE DOCKEY=2")
    w.run("full")
    rows = {r["dockey"]: r for r in w.table()}
    assert rows[1]["shipper"] == "SO-1|x" and rows[3]["shipper"] == "ABC123|x", "concat: text without CHAR padding"
    assert rows[2]["shipper"] is None, "concat is NULL-safe: a NULL input gives NULL, not 'SO-2|None'"
    assert "zz_extra" not in rows[1], "the dropped Firebird-only column was written"
    # the report does not list it as an extra column, and the gate does not need a rule for it
    cols = [c["name"].upper() for c in CAT["salesorder"]["columns"]] + ["ZZ_EXTRA"]
    assert "zz_extra" not in fb_map.report_one(m["salesorder"], cols)["extra"]
    # derive ops: concat details
    d = fb_map.derive
    c = {"op": "concat", "args": ["a", "b"], "sep": ","}
    assert d(c, {"a": D("3.100000"), "b": D("101.5")}) == "3.100000,101.5" and d(c, {"a": 3.5, "b": "x  "}) == "3.5,x"
    assert d(c, {"a": None, "b": D(1)}) is None and d({"op": "concat", "args": ["a", "b"]}, {"a": "x", "b": "y"}) == "xy"
    assert d({"op": "concat", "args": ["a", "b"], "sep": ", "}, {"a": D("1E-7"), "b": 2}) == "0.0000001, 2", "no exponent notation"
    # bad rules are refused at load
    for why, fix in {
        "derive reading a Firebird column the map does not drop": lambda t: t["salesorder"]["resolve"]["shipper"]["derive"]["args"].append("zz_other"),
        "concat with a non-text separator": lambda t: t["salesorder"]["resolve"]["shipper"]["derive"].update({"sep": 1}),
        "sep on an add": lambda t: t["salesorder"]["resolve"]["shipper"]["derive"].update({"op": "add", "sep": ","}),
        "api or carry on a line table without dtlkey/autokey": lambda t: no_line_key(t),
    }.items():
        try:
            T.custom_map(lambda t, fix=fix: (edit(t), fix(t)))
            raise SystemExit(f"{why} was accepted")
        except fb_map.MapError:
            pass
    # --keep-dropped: trial folders only, and then the column IS written (for verify_rules.py --inputs)
    ns = lambda **k: argparse.Namespace(command="full", tables="salesorder", accept_missing="salesorder", keep_dropped=True, **k)
    w2 = T.World(tmap=T.custom_map(edit))
    assert T.fs.command(ns(), w2.cfg, CAT, w2.map, w2.src, w2.st) == 2 and not w2.st.exists("erp_raw/salesorder.parquet"), "kept in the real folder"
    trial = {**w2.cfg, "erpRawPath": "erp_raw_trial"}
    assert T.fs.command(ns(), trial, CAT, w2.map, w2.src, w2.st) == 0
    assert ec.read_parquet(w2.st, "erp_raw_trial/salesorder.parquet").to_pylist()[0]["zz_extra"] == "x"
    print("drop OK: a Firebird-only column is read for a derive and never written; concat is NULL-safe; bad rules refused; --keep-dropped trial only")


def no_line_key(t):
    name = next(n for n, e in MAP.items() if e["kind"] == "line" and not {"dtlkey", "autokey"} & set(e["erp_columns"]))
    col = next(c for c in MAP[name]["erp_columns"] if not c.startswith("_") and c not in (MAP[name]["parent"]["column"],))
    t[name].setdefault("resolve", {})[col] = {"carry": True}


# ---------------------------------------------------------------- 2. the gate, with the rules of the real map
def check_gate():
    t = "customer_sdsbranch"
    e = MAP[t]
    cols = [c["name"].upper() for c in CAT["customer"]["children"]["sdsbranch"]["columns"] if c["name"] != "geocoordinate"] + ["GEOLAT", "GEOLONG"]
    rep = fb_map.report_one(e, cols)
    assert rep["missing"] == [] and rep["extra"] == [] and rep["resolved"] == {"geocoordinate": "derive"} and rep["verify"] == []
    assert not fb_map.gate(MAP, {t: rep}, [t], set()), "a column with a rule must pass"
    bare = fb_map.report_one({**e, "resolve": {}, "unwritten": frozenset()}, cols)
    assert bare["missing"] == ["geocoordinate"]
    assert fb_map.gate(MAP, {t: bare}, [t], set()), "a column with no rule must block the full load"
    assert not fb_map.gate(MAP, {t: bare}, [t], {t}), "--accept-missing stays an override"
    pend = {(c, tuple(tabs)) for c, _, _, tabs in fb_map.pending_rules(MAP)}
    assert not [c for c, _ in pend if c == "geocoordinate"], "both branch rules are verified"
    todo = {n for n, x in MAP.items() if x["resolve"].get("amountwithtax", {}).get("verify")}  # still verify; the rule text differs per null_if_zero
    assert {n for c, tabs in pend if c == "amountwithtax" for n in tabs} == todo
    assert ("amountwithtax", ("deliveryorder_sdsdocdetail", "goodsreceived_sdsdocdetail")) in pend, "null_if_zero false is its own group"
    print("gate OK: resolved column passes, unresolved blocks, --accept-missing overrides; --check-map lists the rules to verify")


# ---------------------------------------------------------------- 3. full load: carry and api columns keep the stored value
def check_full_keeps_carry():
    w = T.World()
    w.run("full")
    add_column(w, "salesorder", "docnosetkey", lambda r: f"D{r['dockey']}")
    add_column(w, "salesorder_sdsdocdetail", "companyitemcode", lambda r: f"C{r['dtlkey']}")
    for table in ("salesorder", "salesorder_sdsdocdetail"):
        add_column(w, table, "_row_hash", lambda r: "hash-written-by-the-api-sync")  # every row looks changed to the first full
    r = w.run("full")
    assert r["updated"] == 5 and r["inserted"] == 0, r
    assert r["carry"]["salesorder"] == {"cols": ["docnosetkey", "im_scan_autokey"], "kept": 5, "rows": 5}, r["carry"]
    assert r["carry"]["salesorder_sdsdocdetail"]["kept"] == 10 and r["carry"]["salesorder_sdsdocdetail"]["rows"] == 10
    assert sorted(x["docnosetkey"] for x in w.table()) == [f"D{k}" for k in range(1, 6)], "a re-written key lost its carry value"
    assert sorted(x["companyitemcode"] for x in w.table("salesorder_sdsdocdetail")) == sorted(f"C{10 * k + j}" for k in range(1, 6) for j in (1, 2))
    # one order edited, one new: the edited keeps its values (lines by dtlkey), the new one is NULL
    w.db.execute("UPDATE SL_SO SET DOCNO='ABC124' WHERE DOCKEY=3")
    w.db.execute("UPDATE SL_SODTL SET QTY='9' WHERE DTLKEY=31")
    w.db.execute("INSERT INTO SL_SO VALUES (6, 'SO-6', '2025-06-01', '100.5', 1, ?, 0, 'x')", (w.u - 5,))
    w.db.execute("INSERT INTO SL_SODTL VALUES (61, 6, 1, 'I1', '5', '100', '6')")
    r = w.run("full")
    assert (r["inserted"], r["updated"]) == (1, 1) and r["carry"]["salesorder"]["kept"] == 1 and r["carry"]["salesorder"]["rows"] == 2, r["carry"]
    heads = {x["dockey"]: x for x in w.table()}
    assert heads[3]["docno"] == "ABC124" and heads[3]["docnosetkey"] == "D3" and heads[6]["docnosetkey"] is None
    lines = {x["dtlkey"]: x for x in w.table("salesorder_sdsdocdetail")}
    assert lines[31]["companyitemcode"] == "C31" and lines[32]["companyitemcode"] == "C32" and lines[61]["companyitemcode"] is None
    # nothing stored (a trial folder): every carry column is NULL, and the report line says so
    w2 = T.World()
    r = w2.run("full")
    assert r["carry"]["salesorder"] == {"cols": ["docnosetkey", "im_scan_autokey"], "kept": 0, "rows": 5}
    assert {x["companyitemcode"] for x in w2.table("salesorder_sdsdocdetail")} == {None}
    print("full OK: carry/api columns keep the stored value for a key already in the file (lines by dtlkey), NULL for a new key; reported")


# ---------------------------------------------------------------- 4. verify_rules.py on a synthetic file
def check_verify_rules():
    root = tempfile.mkdtemp()
    st = ec.LocalStorage(root)
    n = 40
    dec = pa.decimal128(38, 10)
    amount, tax = [D(100 + i) for i in range(n)], [D("6.5")] * n
    with_tax = [a + t for a, t in zip(amount, tax, strict=True)]
    with_tax[3] = with_tax[3] + D("0.004")  # equal at 2 decimals: rounding only
    with_tax[5] = None  # NULL against a value
    with_tax[7] = D(1)  # a real mismatch
    ec.write_parquet(st, "erp_raw/salesorder_sdsdocdetail.parquet", pa.table({
        "dtlkey": pa.array(range(n), pa.int64()), "amount": pa.array(amount, dec), "taxamt": pa.array(tax, dec),
        "localamount": pa.array(amount, dec), "localtaxamt": pa.array([D(0)] * n, dec), "amountwithtax": pa.array(with_tax, dec)}))
    geo = ["3.1, 101.5", "3.2, 101.6", None]
    ec.write_parquet(st, "erp_raw/customer_sdsbranch.parquet", pa.table({
        "dtlkey": pa.array([1, 2, 3], pa.int64()), "geocoordinate": pa.array(geo, pa.string())}))
    ec.write_parquet(st, "trial/customer_sdsbranch.parquet", pa.table({  # what `full --keep-dropped` writes: the Firebird-only columns
        "dtlkey": pa.array([1, 2, 3], pa.int64()), "geolat": pa.array(["3.1", "3.2", None]), "geolong": pa.array(["101.5", "101.6", None])}))
    out = tempfile.mkdtemp()
    a = argparse.Namespace(map=MAP_PATH, path="erp_raw", sample=1000, csv=os.path.join(out, "v.csv"), inputs=None,
                           tables="salesorder_sdsdocdetail,customer_sdsbranch,journalentry_sdsdocdetail")
    said = []
    res = verify_rules.run(a, st, say=said.append)
    by = {(r["table"], r["candidate"]): r for r in res}
    mine = by[("salesorder_sdsdocdetail", "map rule")]
    assert (mine["compared"], mine["matched"], mine["mismatched"], mine["null_mismatch"], mine["rounding_only"]) == (n, n - 3, 1, 1, 1), mine
    assert by[("salesorder_sdsdocdetail", "amount")]["matched"] == 0 and by[("salesorder_sdsdocdetail", "localamount+localtaxamt")]["matched"] == 0
    assert not [k for k in by if k[0] == "customer_sdsbranch"], "a candidate that needs geolat ran without --inputs"
    assert any("skipped: needs ['geolat', 'geolong']" in s for s in said) and any("stored examples: '3.1, 101.5'" in s for s in said)
    assert any("dtlkey=7: stored Decimal('1.0000000000')" in s for s in said), "the mismatching key and both values are shown"
    a.inputs = "trial"
    said.clear()
    res = verify_rules.run(a, st, say=said.append)
    by = {(r["table"], r["candidate"]): r for r in res}
    assert by[("customer_sdsbranch", "map rule")]["matched"] == 3 and by[("customer_sdsbranch", '"lat,long"')]["matched"] == 1  # only the NULL row
    assert any("100%" in s and "geocoordinate" in s for s in said)
    with open(a.csv) as f:
        rows = list(csv.DictReader(f))
    assert set(rows[0]) == {"table", "column", "candidate", "compared", "matched", "mismatched", "null_mismatch", "rounding_only"}
    print("verify OK: exact / rounding / NULL / real mismatch counted apart, candidates compared, first mismatching keys shown, inputs joined by key")


# ---------------------------------------------------------------- 5. compare_full.py
def check_compare_full():
    entry = MAP["salesorder"]  # key dockey; rules: changed (drop), docnosetkey and im_scan_autokey (carry)
    keys = [1, 2, 3, 4]

    def table(**over):
        cols = {"dockey": pa.array(keys, pa.int64()), "docno": pa.array(["A", "B", "C", "D"]),
                "docamt": pa.array([D(1), D(2), D(3), D(4)], pa.decimal128(38, 10)),
                "docnosetkey": pa.array(["x", "y", None, None]), "_row_hash": pa.array(["h"] * 4)}
        cols.update(over)
        return pa.table(cols)

    api = table(changed=pa.array(["0"] * 4))
    trial = table(docnosetkey=pa.array([None] * 4), _row_hash=pa.array(["other recipe"] * 4))  # carry NULL, no `changed`, other hash
    said = []
    _, why = compare_full.compare("salesorder", entry, api, trial, said.append)
    assert why == [], why
    assert any("docnosetkey: rule carry, not compared; 4 of 4 NULL" in s for s in said) and any("changed: rule drop" in s for s in said)
    cases = {
        "an extra column": (trial.append_column("zz", pa.array([1, 2, 3, 4])), "columns only in the trial: ['zz']"),
        "a column the API file has and the trial lacks": (trial.drop_columns(["docno"]), "columns only in the API file: ['docno']"),
        "a type change": (table(docnosetkey=pa.array([None] * 4), docamt=pa.array([1.0, 2.0, 3.0, 4.0])), "type of docamt"),
        "a value diff": (table(docnosetkey=pa.array([None] * 4), docno=pa.array(["A", "B", "X", "D"])), "docno: 1 rows differ"),
        "a NULL against a value": (table(docnosetkey=pa.array([None] * 4), docno=pa.array(["A", None, "C", "D"])), "docno: 1 rows differ"),
        "a decimal diff": (table(docnosetkey=pa.array([None] * 4), docamt=pa.array([D(1), D(2), D("3.0000000001"), D(4)], pa.decimal128(38, 10))), "docamt: 1 rows differ"),
        "another column order": (trial.select(["docno", "dockey", "docamt", "docnosetkey", "_row_hash"]), "column order differs"),
        "duplicate keys": (pa.concat_tables([trial, trial.slice(0, 1)]), "duplicate keys in: ['trial']"),
    }
    for name, (bad, expect) in cases.items():
        _, why = compare_full.compare("salesorder", entry, api, bad, lambda *a: None)
        assert any(expect in x for x in why), f"{name}: expected {expect!r}, got {why}"
    # --api-null-ok: an API NULL is legacy (counted, not compared); an API value must still match
    legacy_api = table(changed=pa.array(["0"] * 4), docno=pa.array(["A", None, "C", "D"]))
    said.clear()
    _, why = compare_full.compare("salesorder", entry, legacy_api, trial, said.append)
    assert any("docno: 1 rows differ" in x for x in why), "without the option an API NULL against a value differs"
    rows, why = compare_full.compare("salesorder", entry, legacy_api, trial, said.append, null_ok={"docno"})
    assert why == [] and any("docno: API NULL (legacy import), 1 rows" in s for s in said)
    assert [r["api_null"] for r in rows if r["column"] == "docno" and r["kind"] == "api_null"] == [1]
    wrong = table(changed=pa.array(["0"] * 4), docno=pa.array(["A", None, "X", "D"]))
    assert any("docno: 1 rows differ" in x for x in compare_full.compare("salesorder", entry, wrong, trial, said.append, null_ok={"docno"})[1])
    # _synced_at written as timestamp[ns] by the API era and timestamp[us, tz=UTC] now: a note, not a failure
    ns = pa.array([dt.datetime(2026, 1, 1)] * 4, pa.timestamp("ns"))
    us = pa.array([dt.datetime(2026, 1, 1, tzinfo=dt.UTC)] * 4, pa.timestamp("us", "UTC"))
    said.clear()
    rows, why = compare_full.compare("salesorder", entry, api.append_column("_synced_at", ns), trial.append_column("_synced_at", us), said.append)
    assert why == [] and any(r["kind"] == "note" and r["column"] == "_synced_at" for r in rows) and any("note: _synced_at" in s for s in said)
    # per differing column: a row whose updatecount changed is "edited"; a difference with the same updatecount is UNEXPLAINED
    uc_api = table(changed=pa.array(["0"] * 4), updatecount=pa.array([1, 1, 1, 1], pa.int64()), docno=pa.array(["A", "B", "C", "D"]))
    uc_trial = table(docnosetkey=pa.array([None] * 4), updatecount=pa.array([1, 2, 1, 1], pa.int64()), docno=pa.array(["A", "b", "c", "D"]))
    said.clear()
    rows, why = compare_full.compare("salesorder", entry, uc_api, uc_trial, said.append)
    assert any("docno: 2 differ: 1 edited, 1 UNEXPLAINED" in s for s in said), said
    assert {r["column"]: r["updatecount_changed"] for r in rows if r["kind"] == "compared"}["docno"] == 1
    assert why == ["docno: 1 rows differ, UNEXPLAINED"], "the updatecount change itself is the edit, not a defect"
    assert len([s for s in said if "API " in s and "trial " in s]) <= 3, "at most 3 examples"
    # the whole command: files in, compare_<table>.csv out, PASS / FAIL
    st = ec.LocalStorage(tempfile.mkdtemp())
    ec.write_parquet(st, "erp_raw/salesorder.parquet", api)
    ec.write_parquet(st, "erp_raw_trial/salesorder.parquet", trial)
    a = argparse.Namespace(map=MAP_PATH, api="erp_raw", trial="erp_raw_trial", tables="salesorder")
    here = os.getcwd()
    os.chdir(tempfile.mkdtemp())
    try:
        assert compare_full.run(a, st, say=lambda *x: None) == {"salesorder": []}
        with open("compare_salesorder.csv") as f:
            assert {r["column"]: r for r in csv.DictReader(f)}["docnosetkey"]["trial_null"] == "4"
        ec.write_parquet(st, "erp_raw_trial/salesorder.parquet", trial.append_column("zz", pa.array([1, 2, 3, 4])))
        assert compare_full.run(a, st, say=lambda *x: None)["salesorder"]
    finally:
        os.chdir(here)
    print("compare OK: PASS on a 1:1 file (carry/api/drop columns listed apart); extra column, type, value, NULL, decimal, order, duplicates all FAIL")


# ---------------------------------------------------------------- 5. the verdict: every difference explained, or UNEXPLAINED
def check_compare_verdict():
    D0 = lambda *v: pa.array([None if x is None else D(x) for x in v], pa.decimal128(38, 10))
    head = MAP["salesorder"]
    line = MAP["salesorder_sdsdocdetail"]

    def header(keys, **over):
        n = len(keys)
        cols = {"dockey": pa.array(keys, pa.int64()), "docno": pa.array([f"SO{k}" for k in keys]),
                "updatecount": pa.array([1] * n, pa.int64()), "printcount": pa.array([0] * n, pa.int64())}
        cols.update(over)
        return pa.table(cols)

    def run(api, trial, entry=head, **kw):
        said = []
        rows, why = compare_full.compare("t", entry, api, trial, said.append, **kw)
        return rows, why, said

    # headers: edited / new / deleted in source are explained
    api = header([1, 2, 3, 4])
    trial = header([1, 2, 3, 5], updatecount=pa.array([1, 2, 1, 1], pa.int64()), docno=pa.array(["SO1", "edited", "SO3", "SO5"]))
    rows, why, said = run(api, trial)
    assert why == [], why
    assert any("edited 1 |" in s and "new 1 |" in s and "deleted in source 1 |" in s and "UNEXPLAINED 0" in s for s in said), said
    # the same header edit without a changed updatecount is a real defect, and it stays a FAIL
    rows, why, said = run(api, header([1, 2, 3, 4], docno=pa.array(["SO1", "edited", "SO3", "SO4"])))
    assert why == ["docno: 1 rows differ, UNEXPLAINED"] and any("dockey=2 API 'SO2' trial 'edited'" in s for s in said), (why, said)
    assert any("UNEXPLAINED 1" in s for s in said)
    # printcount higher in the trial: printed since the API pull. Lower in the trial: a defect
    assert run(api, header([1, 2, 3, 4], printcount=pa.array([0, 3, 0, 0], pa.int64())))[1] == []
    assert run(api.set_column(3, "printcount", pa.array([0, 3, 0, 0], pa.int64())), header([1, 2, 3, 4]))[1] == ["printcount: 1 rows differ, UNEXPLAINED"]
    # base64: the trial holds the bytes, the API the text (utf-8 first, then cp1252)
    b64 = lambda raw: base64.b64encode(raw).decode()
    text_api = header([1, 2, 3, 4], docno=pa.array(["plain", "caf\u00e9", "caf\u00e9", "same"]))
    text_trial = header([1, 2, 3, 4], docno=pa.array(["plain", b64("caf\u00e9".encode()), b64("caf\u00e9".encode("cp1252")), "same"]))
    rows, why, said = run(text_api, text_trial)
    assert why == [] and any("docno: API side decoded (legacy import), 2 rows" in s for s in said), (why, said)
    assert any(r["kind"] == "decoded" and r["rows_differ"] == 2 for r in rows)
    rows, why, said = run(text_api, header([1, 2, 3, 4], docno=pa.array(["plain", b64(b"other"), "cafe", "same"])))
    assert why == ["docno: 2 rows differ, UNEXPLAINED"], why  # base64 of other text, and plain 'cafe' against 'café', are defects
    # a column only the API file has: its NULL count and top 5 values; a rule on it means no failure
    only = header([1, 2, 3, 4]).append_column("changed", pa.array(["0", "0", "0", "1"]))
    rows, why, said = run(only, header([1, 2, 3, 4]))
    assert why == [] and any("changed: only in the API file (rule: drop); NULL 0 of 4; top values: '0' x3; '1' x1" in s for s in said), said
    assert [r["api_null"] for r in rows if r["column"] == "changed" and r["kind"].startswith("only_api")] == [0]
    many = header([1, 2, 3, 4, 5, 6, 7]).append_column("flag", pa.array(list("aaabbcd")))
    assert [s for s in run(many, header([1, 2, 3, 4, 5, 6, 7]))[2] if "flag:" in s][0].endswith("'a' x3; 'b' x2; 'c' x1; 'd' x1"), "sorted by count"
    wide = header(list(range(1, 9))).append_column("zz", pa.array(list("abcdefgh")))
    assert [s for s in run(wide, header(list(range(1, 9))))[2] if "zz:" in s][0].count(" x1") == 5, "top 5 only"

    # lines: explained by their header (dockey)
    def lines(rows_):
        keys, docs = [r[0] for r in rows_], [r[1] for r in rows_]
        return pa.table({"dtlkey": pa.array(keys, pa.int64()), "dockey": pa.array(docs, pa.int64()),
                         "qty": pa.array([r[2] for r in rows_], pa.int64())})

    parent = compare_full.classify(head, api, trial)  # 2 edited, 5 new, 4 deleted
    l_api = lines([(10, 1, 1), (20, 2, 1), (30, 2, 1), (40, 4, 1), (50, 3, 1)])
    l_trial = lines([(10, 1, 1), (20, 2, 9), (31, 2, 1), (50, 3, 1), (60, 5, 1)])
    rows, why, said = run(l_api, l_trial, line, parent=parent)
    assert why == [], (why, said)  # edited line, a line replaced under an edited header, a line of a deleted header, a line of a new header
    assert any("edited 3 |" in s and "new 1 |" in s and "deleted in source 1 |" in s and "UNEXPLAINED 0" in s for s in said), said
    bad_trial = lines([(10, 1, 7), (20, 2, 1), (30, 2, 1), (50, 3, 1), (51, 3, 1), (52, 3, 1), (53, 3, 1), (55, 1, 1)])  # line 10 changed, 4 added under unchanged headers
    rows, why, said = run(l_api, bad_trial, line, parent=parent)
    assert why == ["keys only in one side, UNEXPLAINED: 0 API, 4 trial", "qty: 1 rows differ, UNEXPLAINED"], why
    assert any("UNEXPLAINED only in the trial file, first 3: dtlkey=51 (dockey=3); dtlkey=52 (dockey=3); dtlkey=53 (dockey=3)" in s for s in said), said
    assert any("UNEXPLAINED 5" in s for s in said), "4 lines added under unchanged headers + 1 changed line"
    # a line table whose header files could not be read: nothing is explained
    rows, why, said = run(l_api, l_trial, line, parent=None)
    assert why and any("header table could not be read" in s for s in said)

    # --api-null-ok with a derive column: null_if_zero evidence from the documents the API filled
    def money(rows_):
        keys, docs = [r[0] for r in rows_], [r[1] for r in rows_]
        return pa.table({"dtlkey": pa.array(keys, pa.int64()), "dockey": pa.array(docs, pa.int64()),
                         "amount": D0(*[r[2] for r in rows_]), "taxamt": D0(*[r[3] for r in rows_]), "amountwithtax": D0(*[r[4] for r in rows_])})

    # doc 1 was pulled by the API (one value): its zero lines are NULL in the API. doc 2 was never pulled: its NULLs are not evidence
    m_api = money([(1, 1, 5, 1, 6), (2, 1, 0, 0, None), (3, 1, 0, 0, None), (4, 2, 0, 0, None), (5, 2, 3, 0, None)])
    m_trial = money([(1, 1, 5, 1, 6), (2, 1, 0, 0, None), (3, 1, 0, 0, 0), (4, 2, 0, 0, 0), (5, 2, 3, 0, 3)])
    rows, why, said = run(m_api, m_trial, line, null_ok={"amountwithtax"})
    assert any("lines with result 0 in 1 documents the API filled: API NULL / trial 0: 1; API NULL / trial NULL: 1" in s for s in said), said
    assert any("suggested null_if_zero: true (map now: True)" in s for s in said), said
    assert any(r["kind"] == "null_if_zero" and "suggested null_if_zero: true" in r["note"] for r in rows)
    m_api0 = money([(1, 1, 5, 1, 6), (2, 1, 0, 0, 0), (3, 1, 0, 0, 0)])
    assert any("suggested null_if_zero: false" in s for s in run(m_api0, m_api0, line, null_ok={"amountwithtax"})[2])
    mixed = money([(1, 1, 5, 1, 6), (2, 1, 0, 0, 0), (3, 1, 0, 0, None)])
    assert any("suggested null_if_zero: true (mixed: API NULL 1, API 0 1" in s for s in run(mixed, mixed, line, null_ok={"amountwithtax"})[2])
    assert not any("null_if_zero" in s for s in run(m_api, m_trial, line)[2]), "only for columns in --api-null-ok"

    # the whole command: exit code 0 for PASS (all explained), 1 for FAIL
    st_dir = tempfile.mkdtemp()
    st = ec.LocalStorage(st_dir)
    ec.write_parquet(st, "erp_raw/salesorder.parquet", api)
    ec.write_parquet(st, "erp_raw_trial/salesorder.parquet", trial)
    argv = ["--local", st_dir, "--map", MAP_PATH, "--trial", "erp_raw_trial", "--tables", "salesorder"]
    here = os.getcwd()
    os.chdir(tempfile.mkdtemp())
    try:
        assert compare_full.main(argv) == 0
        ec.write_parquet(st, "erp_raw_trial/salesorder.parquet", header([1, 2, 3, 4], docno=pa.array(["SO1", "edited", "SO3", "SO4"])))
        assert compare_full.main(argv) == 1
        # lines are explained by the header files, which are read even when only the line table is named
        ec.write_parquet(st, "erp_raw_trial/salesorder.parquet", trial)
        ec.write_parquet(st, "erp_raw/salesorder_sdsdocdetail.parquet", l_api)
        ec.write_parquet(st, "erp_raw_trial/salesorder_sdsdocdetail.parquet", l_trial)
        assert compare_full.main([*argv[:-1], "salesorder_sdsdocdetail"]) == 0
    finally:
        os.chdir(here)
    print("verdict OK: edited / new / deleted in source / printed / base64 explained; a real defect stays FAIL; API-only values and null_if_zero evidence printed")


# ---------------------------------------------------------------- 6. null_if_zero per table, and a rule on `changed` of a line table
def check_null_if_zero_and_changed():
    def edit(t):
        t["salesorder_sdsdocdetail"]["resolve"]["amountwithtax"]["derive"]["null_if_zero"] = False  # this table: the API sends 0
        t["salesorder_sdsdocdetail"]["resolve"]["changed"] = {"carry": True}  # a rule on `changed` of a line table (value known only after step 3)

    m = T.custom_map(edit)
    other = next(n for n, e in m.items() if n != "salesorder_sdsdocdetail" and e["kind"] == "line"
                 and e["resolve"].get("amountwithtax", {}).get("derive", {}).get("null_if_zero"))
    here, there = m["salesorder_sdsdocdetail"]["resolve"]["amountwithtax"], m[other]["resolve"]["amountwithtax"]
    row = {"amount": D(0), "taxamt": D(0)}
    assert fb_map.derive(here["derive"], row) == 0 and fb_map.derive(there["derive"], row) is None, "each table keeps its own setting"
    assert m["salesorder_sdsdocdetail"]["resolve"]["changed"]["kind"] == "carry"
    assert MAP["salesorder_sdsdocdetail"]["resolve"]["amountwithtax"]["derive"]["null_if_zero"] is True, "salesorder lines stay true"

    def bad(t):
        t["salesorder_sdsdocdetail"]["resolve"]["changed"] = {"derive": {"op": "add", "args": ["amount", "taxamt"]}}

    try:
        T.custom_map(bad)
    except fb_map.MapError as ex:
        assert "changed" in str(ex), ex
    else:
        raise AssertionError("`changed` is not an erp_catalog column: a derive on it must be refused")
    print("rules OK: null_if_zero is each table's own setting; `changed` takes carry/api/drop on a line table")


# ---------------------------------------------------------------- 7. const: a constant string for a column Firebird does not have
def check_const_rule():
    w = T.World()
    w.run("full")
    lines, heads = w.table("salesorder_sdsdocdetail"), w.table()
    assert len(lines) == 10 and {x["changed"] for x in lines} == {"false"}, "every line carries the constant"
    assert all("changed" not in h for h in heads), "the header's `changed` is a drop: not written at all"
    schema = ec.read_parquet(w.st, "erp_raw/salesorder_sdsdocdetail.parquet").schema
    assert str(schema.field("changed").type) == "string", "an extra column is a STRING, placed by merge() like any extra API field"

    # the constant is part of the row hash: another value, another hash (the header's hash covers its lines)
    def other(t):
        t["salesorder_sdsdocdetail"]["resolve"]["changed"] = {"const": "true"}

    w2 = T.World(tmap=T.custom_map(other))
    w2.run("full")
    assert {x["changed"] for x in w2.table("salesorder_sdsdocdetail")} == {"true"}
    assert {x["_row_hash"] for x in heads}.isdisjoint({x["_row_hash"] for x in w2.table()}), "const is not in the hash"
    # same constant, same hash
    w3 = T.World()
    w3.run("full")
    assert [x["_row_hash"] for x in w3.table()] == [x["_row_hash"] for x in heads]

    # the real map: the six line tables carry it, salesorder's header drops it; null_if_zero as asked for each
    consts = sorted(n for n, e in MAP.items() if e["resolve"].get("changed", {}).get("kind") == "const")
    six = ("salesorder", "salesinvoice", "deliveryorder", "purchaseorder", "purchaseinvoice", "goodsreceived")
    ten = ("cashsales", "customerinvoice", "customerdebitnote", "salesdebitnote", "salescreditnote", "salescancellednote",
           "purchasecancellednote", "purchasereturned", "stockadjustment", "stockissue")  # batch 2
    assert consts == sorted(f"{n}_sdsdocdetail" for n in (*six, *ten, "journalentry", "supplierinvoice", "stocktransfer")), consts
    assert all(MAP[f"{n}_sdsdocdetail"]["resolve"]["changed"]["const"] == "false" for n in (*ten, "journalentry", "supplierinvoice", "stocktransfer"))
    assert MAP["salesorder"]["resolve"]["changed"]["kind"] == "drop"
    nz = {n: MAP[f"{n}_sdsdocdetail"]["resolve"]["amountwithtax"]["derive"].get("null_if_zero", False)
          for n in ("salesorder", "salesinvoice", "purchaseorder", "purchaseinvoice", "deliveryorder", "goodsreceived")}
    assert nz == {"salesorder": True, "salesinvoice": True, "purchaseorder": True, "purchaseinvoice": True, "deliveryorder": False, "goodsreceived": False}, nz
    zero = {"amount": D(0), "taxamt": D(0)}
    assert fb_map.derive(MAP["deliveryorder_sdsdocdetail"]["resolve"]["amountwithtax"]["derive"], zero) == 0, "false: a result of 0 is written as 0"
    assert fb_map.derive(MAP["salesinvoice_sdsdocdetail"]["resolve"]["amountwithtax"]["derive"], zero) is None
    assert all(e["resolve"]["amountwithtax"]["derive"].get("null_if_zero") is True for n, e in MAP.items()
               if n.endswith("_sdsdocdetail") and n not in ("deliveryorder_sdsdocdetail", "goodsreceived_sdsdocdetail") and "amountwithtax" in e["resolve"]), "others unchanged"

    # validation: a constant is a string
    def bad(t):
        t["salesorder_sdsdocdetail"]["resolve"]["changed"] = {"const": False}

    try:
        T.custom_map(bad)
    except fb_map.MapError as ex:
        assert "const must be a string" in str(ex), ex
    else:
        raise AssertionError("a non-string const must be refused")
    print("const OK: written on every line row and in the hash; the header's drop writes no column; null_if_zero true/false per table")


def check_batch2():
    # salescreditnote header: carry (stored value kept, NULL for a new key), so the file has the API file's columns
    sc = MAP["salescreditnote"]
    carried = ("changed", "docnosetkey", "im_scan_autokey")
    assert {c: sc["resolve"][c]["kind"] for c in carried} == dict.fromkeys(carried, "carry")
    assert sc["unwritten"] >= set(carried) and not {r["kind"] for c, r in sc["resolve"].items() if c not in carried}

    def carry_changed(t):  # same rule on the fake header, which has the Firebird column
        t["salesorder"]["resolve"]["changed"] = {"carry": True}

    w = T.World(tmap=T.custom_map(carry_changed))
    w.run("full")
    add_column(w, "salesorder", "changed", lambda r: f"C{r['dockey']}")
    add_column(w, "salesorder", "_row_hash", lambda r: "hash-written-by-the-api-sync")  # every row looks changed to the next full
    w.db.execute("INSERT INTO SL_SO VALUES (6, 'SO-6', '2025-06-01', '100.5', 1, ?, 0, 'x')", (w.u - 5,))
    w.run("full")
    heads = {x["dockey"]: x for x in w.table()}
    assert heads[3]["changed"] == "C3" and "changed" in heads[6] and heads[6]["changed"] is None, "stored value kept, NULL for the new key, column written"

    # marker_blind_columns: validated, and seeded as asked
    assert MAP["customerinvoice"]["marker_blind_columns"] == ["paymentamt"]
    assert MAP["salescreditnote"]["marker_blind_columns"] == ["eiv_utc", "eiv_received_utc", "eiv_validated_utc", "irbm_status", "irbm_uuid", "irbm_longid"]
    for entry, why in ((lambda t: t["salesorder_sdsdocdetail"].update(marker_blind_columns=["qty"]), "line table"),
                       (lambda t: t["salesorder"].update(marker_blind_columns=["nope"]), "unknown column"),
                       (lambda t: t["salesorder"].update(marker_blind_columns="docno"), "not a list")):
        try:
            T.custom_map(entry)
        except fb_map.MapError as ex:
            assert "marker_blind_columns" in str(ex), ex
        else:
            raise AssertionError(f"marker_blind_columns: {why} must be refused")

    # classification: same updatecount and lastmodified + a listed column = marker-blind; an unlisted column or a moved marker is not
    t0, t1 = dt.datetime(2026, 1, 1), dt.datetime(2026, 2, 1)
    entry = {**MAP["salesorder"], "marker_blind_columns": ["docno", "docdesc"]}

    def header(keys, **over):
        n = len(keys)
        cols = {"dockey": pa.array(keys, pa.int64()), "docno": pa.array([f"SO{k}" for k in keys]), "docdesc": pa.array(["d"] * n),
                "other": pa.array(["o"] * n), "updatecount": pa.array([1] * n, pa.int64()), "lastmodified": pa.array([t0] * n, pa.timestamp("us"))}
        cols.update(over)
        return pa.table(cols)

    def run(api, trial):
        said = []
        rows, why = compare_full.compare("t", entry, api, trial, said.append)
        return rows, why, said

    api = header([1, 2, 3, 4, 5])
    trial = header([1, 2, 3, 4, 5], docno=pa.array(["SO1", "x", "x", "SO4", "SO5"]), docdesc=pa.array(["d", "x", "d", "d", "d"]))
    rows, why, said = run(api, trial)
    assert why == [], (why, said)  # docno x2 and docdesc x1 differ: all marker-blind
    assert {r["column"]: r["marker_blind"] for r in rows if r["kind"] == "compared" and r["marker_blind"]} == {"docno": 2, "docdesc": 1}
    assert any("marker-blind change 2 (docno 2, docdesc 1) | UNEXPLAINED 0" in s for s in said), said  # 2 documents; 3 cells counted per column
    assert any("docno: 2 differ: 2 marker-blind change" in s for s in said), said
    # a row that differs in a column not on the list stays UNEXPLAINED, even next to a listed one
    rows, why, said = run(api, header([1, 2, 3, 4, 5], docno=pa.array(["SO1", "x", "SO3", "SO4", "SO5"]), other=pa.array(["o", "x", "o", "o", "o"])))
    assert why == ["other: 1 rows differ, UNEXPLAINED"], why
    assert any("UNEXPLAINED 1" in s and "marker-blind change 1 (docno 1)" in s for s in said), said
    # a moved lastmodified is not blind (and a moved updatecount is an ordinary edit)
    rows, why, _ = run(api, header([1, 2, 3, 4, 5], docno=pa.array(["x", "SO2", "SO3", "SO4", "SO5"]), lastmodified=pa.array([t1] + [t0] * 4, pa.timestamp("us"))))
    assert why == ["docno: 1 rows differ, UNEXPLAINED", "lastmodified: 1 rows differ, UNEXPLAINED"], why
    rows, why, _ = run(api, header([1, 2, 3, 4, 5], docno=pa.array(["x", "SO2", "SO3", "SO4", "SO5"]), updatecount=pa.array([2, 1, 1, 1, 1], pa.int64())))
    assert why == [], why
    # a table with no list: the same difference is UNEXPLAINED
    said = []
    assert compare_full.compare("t", MAP["salesorder"], api, trial, said.append)[1] == ["docno: 2 rows differ, UNEXPLAINED", "docdesc: 1 rows differ, UNEXPLAINED"]
    print("batch 2 OK: carry on the salescreditnote header, marker-blind classification per column")


# ---------------------------------------------------------------- 7. customer_sdsbranch: geocoordinate from geolat + geolong, nothing Firebird-only written
class StubCursor:
    """What fb_source.Session reads: BLOB metadata query (no BLOBs), then one data query."""
    def __init__(self, names, rows):
        self.names, self.data, self.meta = names, rows, False

    def execute(self, sql, params=()):
        self.meta = sql is fb_source.BLOBS

    @property
    def description(self):
        return [(n,) for n in self.names]

    def fetchall(self):
        return [] if self.meta else self.data


def check_geocoordinate():
    e = MAP["customer_sdsbranch"]
    assert e["resolve"]["geocoordinate"]["derive"] == {"op": "concat", "args": ["geolat", "geolong"], "sep": ", "}
    assert e["drop"] == ["GEOLAT", "GEOLONG", "ROWVER"] and e["hidden"] == {"geolat", "geolong"}, "read for the rule, never written"
    sup = MAP["supplier_sdsbranch"]
    assert sup["drop"] == ["GEOLAT", "GEOLONG", "ROWVER"] and sup["resolve"]["geocoordinate"]["derive"] == e["resolve"]["geocoordinate"]["derive"]
    assert e["resolve"]["geocoordinate"]["verify"] is False and sup["resolve"]["geocoordinate"]["verify"] is False and sup["verify"] is False, "both verified"
    cols = [c["name"].upper() for c in CAT["customer"]["children"]["sdsbranch"]["columns"] if c["name"] != "geocoordinate"] + ["GEOLAT", "GEOLONG", "ROWVER"]
    rep = fb_map.report_one(e, cols)
    assert rep["missing"] == [] and rep["extra"] == [], "ROWVER is dropped: not an extra column that would be added to the output"
    assert fb_map.report_one(T.custom_map(lambda t: t["customer_sdsbranch"].update(drop=["GEOLAT", "GEOLONG"]))["customer_sdsbranch"], cols)["extra"] == ["rowver"]

    names = ["DTLKEY", "CODE", "BRANCHNAME", "GEOLAT", "GEOLONG", "ROWVER"]
    data = [(1, "C1", "HQ", "3.1", "101.5", 7), (2, "C1", "KL", 3.2, 101.6, 8), (3, "C1", "JB", None, "103.7", 9)]

    def written(tmap):
        raw = fb_source.Session(StubCursor(names, data))._rows(tmap["customer_sdsbranch"], "SELECT * FROM AR_CUSTOMERBRANCH")
        t = fs.Table("customer", CAT, tmap, fs.DEFAULTS)
        _, _, _, detail = fs.build(t, [{"code": "C1"}], {"sdsbranch": raw}, {}, {})
        return detail["C1"]["sdsbranch"]

    out = written(MAP)
    assert [r["geocoordinate"] for r in out] == ["3.1, 101.5", "3.2, 101.6", None], "concat with a comma and one space; a NULL part gives NULL"
    assert not {"geolat", "geolong", "rowver"} & {k for r in out for k in r}, "Firebird-only columns are not in the output"
    leak = written(T.custom_map(lambda t: t["customer_sdsbranch"].update(drop=["GEOLAT", "GEOLONG"])))
    assert "rowver" in leak[0], "without the drop, ROWVER would have been written (the test sees it)"
    print("geocoordinate OK: concat(geolat, geolong) with a comma, geolat / geolong / rowver read for the rule or dropped, none written")


# ---------------------------------------------------------------- 8. compare_full for a table with no marker
def check_no_marker():
    area, line = MAP["area"], MAP["customer_sdscreditcontrol"]
    assert area["marker"] is None and MAP["customer"]["marker"] == "LASTMODIFIED"

    def master(keys, **over):
        cols = {"code": pa.array([f"A{k:03d}" for k in keys]), "description": pa.array([f"d{k}" for k in keys]), "isactive": pa.array(["1"] * len(keys))}
        cols.update(over)
        return pa.table(cols)

    def run(api, trial, entry=area, **kw):
        said = []
        rows, why = compare_full.compare("t", entry, api, trial, said.append, **kw)
        return rows, why, said

    n = 200
    api = master(range(n))

    def differ(col, count, value=lambda i: f"changed{i}"):
        vals = [value(i) if i < count else f"d{i}" for i in range(n)]
        return master(range(n), **{col: pa.array(vals)})

    # new and deleted (key presence) are explained; nothing differs: PASS
    rows, why, said = run(master(range(1, n)), master(list(range(1, n - 1)) + [n + 5]))
    assert why == [] and compare_full.verdict(why).startswith("PASS"), why
    assert any("1 deleted in source, 1 new" in s for s in said), said
    # 1 of 200 rows differ (0.5%): PASS, but shown as an unverifiable edit, with its sample, and never UNEXPLAINED
    rows, why, said = run(api, differ("description", 1))
    assert why == [] and any("description: 1 differ: 1 unverifiable edit (no marker) = 0.5% of 200 joined rows" in s and "code=A000 API 'd0' trial 'changed0'" in s for s in said), said
    assert any("| unverifiable edit (no marker) 1 | UNEXPLAINED 0" in s for s in said), said
    assert [r["unverifiable"] for r in rows if r["column"] == "description"] == [1] and all(not r.get("unexplained") for r in rows)
    # 2 of 200 (1.0%): not under 1%: REVIEW, not FAIL, and not SYSTEMATIC
    rows, why, said = run(api, differ("description", 2))
    assert len(why) == 1 and why[0].startswith("REVIEW: 2 unverifiable rows") and "1.00%" in why[0] and compare_full.verdict(why) == "REVIEW", why
    assert not any("SYSTEMATIC" in s for s in said)
    # exactly 5% of the joined rows is not SYSTEMATIC (over 5% is), still REVIEW for the 1% rule
    assert [w for w in run(api, differ("description", 10))[1] if "SYSTEMATIC" in w] == []
    rows, why, said = run(api, differ("description", 11, lambda i: "x" * 200))
    assert any(w.startswith("REVIEW: SYSTEMATIC") and "description 11" in w for w in why), why
    assert compare_full.verdict(why) == "REVIEW"
    line_ = next(s for s in said if s.startswith("   description:"))
    assert "SYSTEMATIC, likely a rule defect" in line_ and "5.5% of 200" in line_, line_
    assert line_.count(" API ") == 5 and ("'" + "x" * 80 + "'...") in line_ and "x" * 81 not in line_, "5 samples, 80 characters each"
    # another column on the list stays separate: only the SYSTEMATIC one is named
    both = master(range(n), description=differ("description", 11).column("description"), isactive=pa.array(["0"] + ["1"] * (n - 1)))
    assert [w for w in run(api, both)[1] if w.startswith("REVIEW: SYSTEMATIC")] == ["REVIEW: SYSTEMATIC (over 5% of 200 joined rows), likely a rule defect: description 11"]
    # structure problems are still a FAIL, next to a REVIEW
    rows, why, said = run(api, differ("description", 11).drop_columns(["isactive"]))
    assert compare_full.verdict(why) == "FAIL" and any(w.startswith("columns only in the API file") for w in why), why
    # --api-null-ok is honoured: an API NULL is not compared
    nul = master(range(n), description=pa.array([None] * 50 + [f"d{i}" for i in range(50, n)]))
    assert run(nul, differ("description", 0), null_ok={"description"})[1] == []
    assert run(nul, differ("description", 0))[1] != [], "without it the NULLs are differences"
    # a table WITH a marker behaves as before: no updatecount to explain it, so UNEXPLAINED / FAIL, never REVIEW
    rows, why, _ = run(api, differ("description", 1), MAP["customer"])
    assert why == ["description: 1 rows differ, UNEXPLAINED"] and compare_full.verdict(why) == "FAIL"
    # lines follow their header: a line added under a customer on both sides is an unverifiable edit; a line of a new customer is explained
    heads = compare_full.classify(MAP["customer_sdscreditcontrol"] | {"key": "code"}, master([1, 2]), master([1, 2, 3]))
    lines = lambda keys, parents: pa.table({"dtlkey": pa.array(keys, pa.int64()), "code": pa.array(parents), "doctype": pa.array(["x"] * len(keys))})
    rows, why, said = run(lines([1, 2], ["A001", "A002"]), lines([1, 2, 3, 4], ["A001", "A002", "A001", "A003"]), line, parent=heads, no_marker=True)
    assert why == [] or all(w.startswith("REVIEW") for w in why), why  # 1 line under an existing customer: 1 of 2 joined rows is far over 1%
    assert any("1 new" in s and "1 unverifiable edit (no marker)" in s for s in said), said
    assert compare_full.verdict(why) == "REVIEW"
    # the whole command: exit code 2 for REVIEW, 0 for PASS, 1 for FAIL
    st_dir = tempfile.mkdtemp()
    st = ec.LocalStorage(st_dir)
    ec.write_parquet(st, "erp_raw/area.parquet", api)
    argv = ["--local", st_dir, "--map", MAP_PATH, "--trial", "erp_raw_trial", "--tables", "area"]
    here = os.getcwd()
    os.chdir(tempfile.mkdtemp())
    try:
        for trial, code in ((api, 0), (differ("description", 11), 2), (differ("description", 11).drop_columns(["isactive"]), 1)):
            ec.write_parquet(st, "erp_raw_trial/area.parquet", trial)
            assert compare_full.main(argv) == code, code
    finally:
        os.chdir(here)
    print("no-marker OK: new/deleted by key, differing columns are unverifiable edits with count, percent and 5 samples; SYSTEMATIC over 5%; PASS under 1%, else REVIEW (exit 2)")


# ---------------------------------------------------------------- 9. evidence: trailing-space class (printed only, no verdict changes)
def check_trailing_space_evidence():
    t1, t2 = dt.datetime(2026, 1, 1), dt.datetime(2026, 2, 1)
    head = MAP["salesorder"]

    def header(docno, synced):
        n = len(docno)
        return pa.table({"dockey": pa.array(range(1, n + 1), pa.int64()), "docno": pa.array(docno), "updatecount": pa.array([1] * n, pa.int64()),
                         "_synced_at": pa.array(synced, pa.timestamp("us"))})

    # rows 1, 2 and 5 are the class (API ends with spaces, trial is the same text without them); 4 differs for real;
    # 6 ends with a TAB, which is not a space, so it is not in the class; 3 is equal
    api = header(["a ", "b  ", "c", "d", "e ", "f\t"], [t1, t1, t1, t1, t2, t2])
    trial = header(["a", "b", "c", "DIFF", "e", "f"], [t2] * 6)
    said = []
    why = compare_full.compare("t", head, api, trial, said.append)[1]
    assert why == ["docno: 5 rows differ, UNEXPLAINED"], why  # the classification is what it was without the evidence
    ev = [s for s in said if "evidence" in s or s.startswith("      ")]
    assert ev[0] == "   docno: evidence: trailing-space class: 3 rows where the API value without trailing spaces equals the trial value", ev
    assert f"top 3: {t1} x2; {t2} x1" in ev[1] and f"top 3: {t1} x4; {t2} x2" in ev[2], ev
    assert f"({t1}) and a docno ending with a space: 1" in ev[3], ev  # row 5 only: its _synced_at is not the most common, and it ends with a space
    assert ev[4].endswith("dockey=1 'a ' 'a'; dockey=2 'b  ' 'b'; dockey=5 'e ' 'e'"), ev[4]
    assert said.index(ev[0]) == next(i for i, s in enumerate(said) if s.startswith("   docno: 5 differ")) + 1, "right after the column's line"
    # no such rows (a tab, a real difference): nothing printed, same verdict
    said = []
    assert compare_full.compare("t", head, header(["f\t", "d"], [t1, t1]), header(["f", "DIFF"], [t1, t1]), said.append)[1] == ["docno: 2 rows differ, UNEXPLAINED"]
    assert not any("evidence" in s for s in said), said
    # a value that is long is cut at 80 characters; a file without _synced_at says so
    said = []
    plain = pa.table({"dockey": pa.array([1], pa.int64()), "docno": pa.array(["x" * 100 + " "]), "updatecount": pa.array([1], pa.int64())})
    compare_full.compare("t", head, plain, plain.set_column(1, "docno", pa.array(["x" * 100])), said.append)
    assert any("no _synced_at in the API file" in s for s in said) and any("'" + "x" * 80 + "'..." in s for s in said), said
    print("evidence OK: trailing-space class counted with _synced_at tops, rows ending with a space off the common _synced_at, 3 samples; verdict unchanged")


# ---------------------------------------------------------------- 10. lastmodified as the edit proof where there is no updatecount
def check_lastmodified_proof():
    cust, line = MAP["customer"], MAP["customer_sdscreditcontrol"]
    assert cust["marker"] == "LASTMODIFIED" and "updatecount" not in cust["erp_columns"]

    def master(lm, name=None, key="code"):
        n = len(lm)
        return pa.table({"code": pa.array([f"C{k}" for k in range(n)]), "companyname": pa.array(name or [f"n{k}" for k in range(n)]),
                         "lastmodified": pa.array(lm, pa.int64())})

    def run(api, trial, entry=cust, **kw):
        said = []
        rows, why = compare_full.compare("t", entry, api, trial, said.append, **kw)
        return rows, why, said

    api = master([100, 100, 100, 100])
    # lastmodified moved: edited, so the other columns of that row are explained
    rows, why, said = run(api, master([100, 101, 100, 100], name=["n0", "changed", "n2", "n3"]))
    assert why == [], (why, said)
    assert any("edited 1 |" in s and "UNEXPLAINED 0" in s for s in said), said
    # a different column with the same lastmodified stays UNEXPLAINED
    rows, why, said = run(api, master([100, 100, 100, 100], name=["n0", "changed", "n2", "n3"]))
    assert why == ["companyname: 1 rows differ, UNEXPLAINED"] and any("C1 API 'n1' trial 'changed'" in s or "code=C1 API 'n1' trial 'changed'" in s for s in said), (why, said)
    # lastmodified as a string (tax): compared as stored
    tx = MAP["tax"]
    assert tx["marker"] == "LASTMODIFIED"
    t_api = pa.table({"autokey": pa.array([1, 2], pa.int64()), "description": pa.array(["a", "b"]), "lastmodified": pa.array(["2026-01-01T00:00:00.000Z"] * 2)})
    t_trial = pa.table({"autokey": pa.array([1, 2], pa.int64()), "description": pa.array(["a", "B"]), "lastmodified": pa.array(["2026-01-01T00:00:00.000Z", "2026-02-01T00:00:00.000Z"])})
    assert run(t_api, t_trial, tx)[1] == []
    assert run(t_api, t_trial.set_column(2, "lastmodified", t_api["lastmodified"]), tx)[1] == ["description: 1 rows differ, UNEXPLAINED"]
    # a document table with updatecount does not use lastmodified: the same lastmodified change is UNEXPLAINED there
    so = MAP["salesorder"]
    d = lambda lm: pa.table({"dockey": pa.array([1, 2], pa.int64()), "updatecount": pa.array([1, 1], pa.int64()), "lastmodified": pa.array(lm, pa.int64())})
    assert run(d([5, 5]), d([5, 6]), so)[1] == ["lastmodified: 1 rows differ, UNEXPLAINED"]

    # lines follow the header: a line of an edited customer (changed, replaced, added) is explained; under an unedited one it is not
    heads = compare_full.classify(cust, api, master([100, 101, 100, 100]))  # C1 edited
    lines = lambda rows_: pa.table({"dtlkey": pa.array([r[0] for r in rows_], pa.int64()), "code": pa.array([r[1] for r in rows_]),
                                    "doctype": pa.array([r[2] for r in rows_])})
    l_api = lines([(1, "C1", "x"), (2, "C2", "x")])
    rows, why, said = run(l_api, lines([(1, "C1", "y"), (2, "C2", "x"), (3, "C1", "x")]), line, parent=heads, no_marker=False)
    assert why == [], (why, said)
    rows, why, said = run(l_api, lines([(1, "C1", "x"), (2, "C2", "y")]), line, parent=heads, no_marker=False)
    assert why == ["doctype: 1 rows differ, UNEXPLAINED"], why
    # the whole command reads the header files for the lines (customer has a marker, so run() does not use the no-marker mode for them)
    st_dir = tempfile.mkdtemp()
    st = ec.LocalStorage(st_dir)
    ec.write_parquet(st, "erp_raw/customer.parquet", api)
    ec.write_parquet(st, "erp_raw/customer_sdscreditcontrol.parquet", l_api)
    ec.write_parquet(st, "erp_raw_trial/customer.parquet", master([100, 101, 100, 100]))
    ec.write_parquet(st, "erp_raw_trial/customer_sdscreditcontrol.parquet", lines([(1, "C1", "y"), (2, "C2", "x")]))
    argv = ["--local", st_dir, "--map", MAP_PATH, "--trial", "erp_raw_trial", "--tables", "customer,customer_sdscreditcontrol"]
    here = os.getcwd()
    os.chdir(tempfile.mkdtemp())
    try:
        assert compare_full.main(argv) == 0
        ec.write_parquet(st, "erp_raw_trial/customer_sdscreditcontrol.parquet", lines([(1, "C1", "x"), (2, "C2", "y")]))
        assert compare_full.main(argv) == 1
    finally:
        os.chdir(here)
    print("lastmodified OK: the edit proof of a marker table without updatecount (also as a string); same lastmodified stays UNEXPLAINED; lines follow the customer")


# ---------------------------------------------------------------- 11. trim_trailing_spaces: a per-table switch for CHAR padding
def check_trim_trailing_spaces():
    # the default is today's behaviour: spaces only, tab and newline stay
    assert fs.typed_value("X  ", "STRING", 0) == "X" and fs.typed_value("t\t", "STRING", 0) == "t\t" and fs.typed_value("n\n ", "STRING", 0) == "n\n"
    assert fs.typed_value("X ", "STRING", 0, trim=False) == "X " and fs.typed_value("ab  ", "STRING", 0, trim=False) == "ab  "

    def table(tmap):
        t = fs.Table("salesorder", CAT, tmap, fs.DEFAULTS)
        rows = [{"dockey": 1, "docno": "X ", "docdesc": "ab  "}]
        lines = {"sdsdocdetail": [{"dtlkey": 11, "dockey": 1, "itemcode": "I1  "}]}
        _, heads, _, detail = fs.build(t, rows, lines, {}, {})
        return heads[1], detail[1]["sdsdocdetail"][0]

    head, line = table(MAP)
    assert (head["docno"], line["itemcode"]) == ("X", "I1"), "default: trimmed"

    def header_only(t):
        t["salesorder"]["trim_trailing_spaces"] = False

    head, line = table(T.custom_map(header_only))
    assert head["docno"] == "X " and head["docdesc"] == "ab  " and line["itemcode"] == "I1", "false on the header: its strings untouched, the line table has its own setting"

    def line_only(t):
        t["salesorder_sdsdocdetail"]["trim_trailing_spaces"] = False

    head, line = table(T.custom_map(line_only))
    assert head["docno"] == "X" and line["itemcode"] == "I1  "
    # the hash sees the difference (a re-load rewrites the rows)
    assert fs.row_hash({"docno": "X"}, {}) != fs.row_hash({"docno": "X "}, {})

    # only these six carry the option
    four = {"account", "batch", "customer", "customer_sdsbranch", "supplier", "supplier_sdsbranch"}
    assert sorted(n for n in MAP if "trim_trailing_spaces" in json.load(open(MAP_PATH))["tables"][n]) == sorted(four)
    assert {n for n, e in MAP.items() if e["trim_trailing_spaces"] is False} == four
    assert all(e["trim_trailing_spaces"] is True for n, e in MAP.items() if n not in four)

    # a non-boolean is refused, by load_map and by `--check-map`
    for bad_value in ("false", 0, None):
        def bad(t, v=bad_value):
            t["account"]["trim_trailing_spaces"] = v

        try:
            T.custom_map(bad)
        except fb_map.MapError as ex:
            assert "trim_trailing_spaces must be true or false" in str(ex) and "account" in str(ex), ex
        else:
            raise AssertionError(f"trim_trailing_spaces={bad_value!r} must be refused")
    doc = json.load(open(MAP_PATH))
    doc["tables"]["account"]["trim_trailing_spaces"] = "false"
    d = tempfile.mkdtemp()
    json.dump(doc, open(os.path.join(d, "bad.json"), "w"))
    json.dump({"firebirdHost": "h", "firebirdDatabase": "d", "readerUser": "r", "storageAccount": "a", "storageContainer": "c",
               "mapPath": os.path.join(d, "bad.json")}, open(os.path.join(d, "site.json"), "w"))
    try:
        fs.main(["--check-map", "--config", os.path.join(d, "site.json")])
    except (fb_map.MapError, SystemExit) as ex:
        assert "trim_trailing_spaces must be true or false" in str(ex), ex
    else:
        raise AssertionError("--check-map accepted \"false\" as a string")
    print("trim OK: default trims spaces only; false keeps 'X ' and two spaces on that table (a line table has its own); only account, batch, customer, supplier and their branch tables; a non-boolean is refused by --check-map")


# ---------------------------------------------------------------- 12. full --skip-lines
def check_skip_lines():
    import contextlib
    import io

    # the two lines passed compare_full and are no longer flagged: flag them here, in a copy, to test the gate (never the shared MAP)
    flagged = T.custom_map(lambda t: [t[x].update(verify=True) for x in ("customer_sdsbankacc", "customer_sdstariff")])

    def world(tmap=flagged):
        w = T.World(tmap=tmap)
        w.db.executescript("""
            CREATE TABLE AR_CUSTOMER (CODE TEXT, COMPANYNAME TEXT, LASTMODIFIED INTEGER);
            CREATE TABLE AR_CUSTOMERBRANCH (DTLKEY INTEGER, CODE TEXT, BRANCHNAME TEXT, GEOLAT TEXT, GEOLONG TEXT, ROWVER INTEGER);
            CREATE TABLE AR_CUSTOMERCRCTRL (DTLKEY INTEGER, CODE TEXT, DOCTYPE TEXT);
            CREATE TABLE AR_CUSTOMERBANKACC (CODE TEXT, BANKNAME TEXT);
            CREATE TABLE AR_CUSTOMERTARIFF (CODE TEXT, TARIFF TEXT);
            INSERT INTO AR_CUSTOMER VALUES ('C1', 'One', 1), ('C2', 'Two', 2);
            INSERT INTO AR_CUSTOMERBRANCH VALUES (1, 'C1', 'HQ', '3.1', '101.5', 1), (2, 'C2', 'KL', '3.2', '101.6', 1);
            INSERT INTO AR_CUSTOMERCRCTRL VALUES (10, 'C1', 'SO'), (11, 'C2', 'SI');""")
        return w

    def ns(tables="customer", skip="", command="full"):
        return argparse.Namespace(command=command, tables=tables, accept_missing="customer", keep_dropped=False, skip_lines=skip)

    def command(w, **k):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = T.fs.command(ns(**k), w.cfg, CAT, w.map, w.src, w.st)
        return code, out.getvalue()

    assert not MAP["customer_sdsbankacc"]["verify"] and flagged["customer_sdsbankacc"]["verify"] and flagged["customer_sdstariff"]["verify"] and not flagged["customer_sdsbranch"]["verify"]
    skip = "customer_sdsbankacc,customer_sdstariff"  # the two verify lines of customer; the other two lines load
    w = world()
    code, out = command(w)
    assert code == 2 and "customer_sdsbankacc: marked verify" in out and not w.st.exists("erp_raw/customer.parquet"), "a verify line that is not skipped still blocks"
    code, out = command(w, skip="customer_sdsbankacc")
    assert code == 2 and "customer_sdstariff: marked verify" in out and "customer_sdsbankacc: marked verify" not in out, "only the skipped one is out of the gate"
    api_files = {f"erp_raw/{n}.parquet": pa.table({"dtlkey": pa.array([999], pa.int64()), "code": pa.array(["OLD"])})
                 for n in ("customer_sdsbankacc", "customer_sdstariff")}  # the API's files, which must stay
    for path, t in api_files.items():
        ec.write_parquet(w.st, path, t)
    before = {path: w.st.read(path) for path in api_files}
    w.sql.clear()  # the blocked runs above read the column lists of the tables they checked
    code, out = command(w, skip=skip)
    assert code == 0, out
    assert out.splitlines()[0] == "skipped line tables (stay on the API sync): customer_sdsbankacc, customer_sdstariff", out
    assert "NOTE customer: its row hash covers only the loaded lines and will change once the skipped lines (customer_sdsbankacc, customer_sdstariff) are included later" in out, out
    assert [r["code"] for r in w.table("customer")] == ["C1", "C2"], "the header loaded"
    assert len(w.table("customer_sdsbranch")) == 2 and len(w.table("customer_sdscreditcontrol")) == 2, "and its other two lines"
    assert {path: w.st.read(path) for path in api_files} == before, "the skipped files are untouched"
    assert w.sql and not any("BANKACC" in q or "TARIFF" in q for q in w.sql), "the skipped line tables are not read, not even their column lists"
    # not in the hash: a bank account row that is skipped does not change the header's hash; including the skipped lines does (for every header)
    w3 = world()
    w3.db.execute("INSERT INTO AR_CUSTOMERBANKACC VALUES ('C1', 'MAYBANK')")
    assert command(w3, skip=skip)[0] == 0
    w2 = world(MAP)  # the real map: the two lines are not flagged
    w2.db.execute("INSERT INTO AR_CUSTOMERBANKACC VALUES ('C1', 'MAYBANK')")
    assert command(w2)[0] == 0
    h1, h2, h3 = ({r["code"]: r["_row_hash"] for r in x.table("customer")} for x in (w, w2, w3))
    assert h1 == h3, "the skipped bank account row is not in the hash"
    assert all(h1[k] != h2[k] for k in h1), "with the skipped lines included the hash changes (that is what the NOTE says)"
    # a skipped line table must be a line table of a requested header; never one that is itself requested; full only
    for tables, skip, why in (("customer", "nope", "not a mapped table"), ("customer", "customer", "named in --tables"), ("customer", "supplier", "not a line table"),
                              ("customer", "salesorder_sdsdocdetail", "its header salesorder is not among the requested --tables"),
                              ("customer,customer_sdsbranch", "customer_sdsbranch", "named in --tables")):
        w3 = world()
        try:
            command(w3, tables=tables, skip=skip)
        except SystemExit as ex:
            assert why in str(ex), (skip, str(ex))
        else:
            raise AssertionError(f"--skip-lines {skip} with --tables {tables} was accepted")
        assert not w3.st.exists("erp_raw/customer.parquet") and not w3.sql, "nothing was read or written"
    w4 = world()
    try:
        command(w4, skip="customer_sdsbankacc", command="incremental")
    except SystemExit as ex:
        assert "`full` only" in str(ex)
    else:
        raise AssertionError("--skip-lines on incremental was accepted")
    # without the option nothing changes
    assert "skipped" not in command(world())[1]
    print("skip-lines OK: header + line load while a verify line is skipped (untouched file, not read, not hashed); unskipped verify line blocks; bad names refused")


# ---------------------------------------------------------------- 13. customer: exact strings, marker-blind `outstanding`, evidence for --api-null-ok columns
def check_customer_and_null_evidence():
    four = {n for n, e in MAP.items() if e["trim_trailing_spaces"] is False}
    assert {"customer", "customer_sdsbranch"} <= four and MAP["customer_sdscreditcontrol"]["trim_trailing_spaces"] is True
    assert MAP["customer"]["marker_blind_columns"] == ["outstanding"]
    assert sorted(n for n, e in MAP.items() if e.get("marker_blind_columns")) == ["customer", "customerinvoice", "salescreditnote", "supplier", "supplierinvoice"]

    # strings of customer and its branch lines are exact; the credit-control lines (their own setting) are trimmed and still meet their customer
    t = fs.Table("customer", CAT, MAP, fs.DEFAULTS)
    rows = [{"code": "C1  ", "companyname": "One  "}]
    lines = {"sdsbranch": [{"dtlkey": 1, "code": "C1  ", "branchname": "HQ  ", "geolat": None, "geolong": None}],
             "sdscreditcontrol": [{"dtlkey": 2, "code": "C1  ", "doctype": "SO  "}]}
    _, heads, _, detail = fs.build(t, rows, lines, {}, {})
    (key,) = heads
    assert key == "C1  " and heads[key]["companyname"] == "One  "
    assert detail[key]["sdsbranch"][0]["branchname"] == "HQ  " and detail[key]["sdsbranch"][0]["code"] == "C1  "
    assert [r["doctype"] for r in detail[key]["sdscreditcontrol"]] == ["SO"], "the line of the padded customer was kept (it meets its header without the padding)"

    # `outstanding` moves no marker: marker-blind for customer, which has lastmodified but no updatecount
    cust = MAP["customer"]

    def master(lm, outstanding, name):
        return pa.table({"code": pa.array(["A", "B", "C"]), "companyname": pa.array(name), "outstanding": pa.array(outstanding, pa.int64()),
                         "lastmodified": pa.array(lm, pa.int64())})

    def run(api, trial):
        said = []
        why = compare_full.compare("t", cust, api, trial, said.append)[1]
        return why, said

    api = master([1, 1, 1], [10, 20, 30], ["a", "b", "c"])
    why, said = run(api, master([1, 1, 1], [11, 20, 30], ["a", "b", "c"]))
    assert why == [] and any("marker-blind change 1 (outstanding 1)" in s for s in said), (why, said)
    why, said = run(api, master([1, 1, 1], [10, 20, 30], ["a", "B", "c"]))
    assert why == ["companyname: 1 rows differ, UNEXPLAINED"], "another column with the same lastmodified stays UNEXPLAINED"
    why, said = run(api, master([1, 2, 1], [10, 21, 30], ["a", "b", "c"]))
    assert why == [] and any("edited 1 |" in s and "marker-blind change 0" in s for s in said), "a moved lastmodified: an ordinary edit"
    try:
        T.custom_map(lambda m: m["customer_sdsbranch"].update(marker_blind_columns=["code"]))
    except fb_map.MapError as ex:
        assert "header or master" in str(ex)
    else:
        raise AssertionError("a line table cannot have marker_blind_columns")

    # --api-null-ok evidence: counts, _synced_at of the API-NULL rows, samples (differing first), cut at 80; the verdict is the same
    t1, t2 = dt.datetime(2026, 1, 1), dt.datetime(2026, 2, 1)
    so = MAP["salesorder"]

    def header(docno, synced):
        n = len(docno)
        return pa.table({"dockey": pa.array(range(1, n + 1), pa.int64()), "docno": pa.array(docno), "updatecount": pa.array([1] * n, pa.int64()),
                         "_synced_at": pa.array(synced, pa.timestamp("us"))})

    long = "z" * 100
    api = header([None, None, "x", "y", long], [t1, t2, t1, t1, t1])
    trial = header(["a", None, "x", "Y", long + "!"], [t1] * 5)

    def go(null_ok):
        said = []
        why = compare_full.compare("t", so, api, trial, said.append, null_ok=null_ok)[1]
        return why, said

    why, said = go({"docno"})
    assert why == ["docno: 2 rows differ, UNEXPLAINED"], why  # y/Y and the long value; the API NULLs are not compared, as before
    ev = next(i for i, s in enumerate(said) if "evidence: --api-null-ok" in s)
    assert said[ev].endswith("API NULL and trial not NULL: 1; both non-NULL: 3, equal 1, differ 2"), said[ev]
    assert f"top 3: {t1} x1; {t2} x1" in said[ev + 1] or f"top 3: {t2} x1; {t1} x1" in said[ev + 1], said[ev + 1]
    smp = said[ev + 2]
    assert smp.index("dockey=4 API 'y' trial 'Y'") < smp.index("dockey=5") < smp.index("dockey=3 API 'x' trial 'x'"), smp
    assert ("'" + "z" * 80 + "'...") in smp and "z" * 81 not in smp
    # off-mode API-NULL rows: the table's most common API _synced_at is t1 (4 of 5 rows); dockey 2 (API NULL, stamped t2) is the odd one
    odd = next(s for s in said if "not the table's most common" in s)
    assert odd.endswith(f"({t1}): 1; trial NULL 1, trial not NULL 0"), odd  # its trial value is NULL too: no samples
    said = []
    trial2 = header(["a", "q", "x", "Y", long + "!"], [t1] * 5)
    why2 = compare_full.compare("t", so, api, trial2, said.append, null_ok={"docno"})[1]
    assert why2 == why, "the odd-row line changes no verdict"
    odd = next(s for s in said if "not the table's most common" in s)
    assert odd.endswith(f"({t1}): 1; trial NULL 0, trial not NULL 1; samples: dockey=2 trial 'q'"), odd
    assert not any("evidence: --api-null-ok" in s for s in go(set())[1]), "only for the columns named in --api-null-ok"
    assert go(set())[0] != why, "(without it the API NULLs are differences, as before)"
    print("customer OK: exact strings kept, lines meet a padded customer, outstanding marker-blind, --api-null-ok evidence printed, verdict unchanged")


# ---------------------------------------------------------------- 14. journalentry: the guessed localcrwithtax / localdrwithtax rules
def check_journal_guess():
    e = MAP["journalentry_sdsdocdetail"]
    assert MAP["journalentry"]["resolve"] == {}
    assert {c: (r["kind"], r["derive"], r["verify"]) for c, r in e["resolve"].items() if c != "changed"} == {
        "localcrwithtax": ("derive", {"op": "add", "args": ["localcr", "localtaxamt"], "null_if_zero": False}, False),
        "localdrwithtax": ("derive", {"op": "add", "args": ["localdr", "localtaxamt"], "null_if_zero": False}, False)}, "verified against the API: no verify, no null_if_zero"
    assert e["resolve"]["changed"]["const"] == "false" and not e["verify"] and {"localcr", "localdr", "localtaxamt"} <= set(e["erp_columns"])
    D = decimal.Decimal
    d = fb_map.derive
    assert d(e["resolve"]["localcrwithtax"]["derive"], {"localcr": D("10"), "localtaxamt": D("0.6")}) == D("10.6")
    assert d(e["resolve"]["localdrwithtax"]["derive"], {"localdr": D(0), "localtaxamt": D(0)}) == D(0), "a zero side stays 0, not NULL"
    assert not any("journalentry_sdsdocdetail" in tabs for _, _, _, tabs in fb_map.pending_rules(MAP)), "nothing left to verify"
    for t in ("salesquotation", "purchasedebitnote", "purchaserequest"):
        assert not MAP[t]["verify"] and not MAP[f"{t}_sdsdocdetail"]["verify"] and not any(r["verify"] for r in MAP[f"{t}_sdsdocdetail"]["resolve"].values())
    print("journal OK: localcrwithtax / localdrwithtax = add(local side, localtaxamt) without null_if_zero, verified, changed = const false")


# ---------------------------------------------------------------- 15. supplier like customer; a table with no key is compared as row multisets
def check_keyless_and_supplier():
    assert MAP["supplier"]["trim_trailing_spaces"] is False and MAP["supplier_sdsbranch"]["trim_trailing_spaces"] is False
    assert MAP["supplier"]["marker_blind_columns"] == ["outstanding"] and not MAP["supplier_sdsbranch"].get("marker_blind_columns")
    assert MAP["supplier_sdscreditcontrol"]["trim_trailing_spaces"] is True and not MAP["supplier"]["verify"] and not MAP["supplier_sdsbranch"]["verify"], "verified"

    ent = MAP["customer_sdsbankacc"]
    assert ent["key"] is None
    ent_carry = {**ent, "resolve": {"ref": {"kind": "carry", "carry": True, "verify": False}}}

    def tab(rows, **extra):
        cols = {"code": [r[0] for r in rows], "bank": [r[1] for r in rows], "accno": [r[2] for r in rows]}
        cols.update({k: v for k, v in extra.items()})
        return pa.table({k: pa.array(v) for k, v in cols.items()})

    def run(api, trial, entry=ent, **kw):
        said = []
        rows, why = compare_full.compare_multiset("t", entry, api, trial, said.append, **kw)
        return rows, why, said

    base = [("C1", "MBB", "111"), ("C1", "MBB", "111"), ("C2", "CIMB", "222"), ("C3", None, "333")]
    api = tab(base, _synced_at=[1, 2, 3, 4], ref=["x", "y", "z", "w"])  # _synced_at and the carry column are left out
    trial = tab(list(reversed(base)), _row_hash=["a", "b", "c", "d"])  # any order, duplicates counted
    rows, why, said = run(api, trial, ent_carry)
    assert why == [] and compare_full.verdict(why).startswith("PASS"), (why, said)
    assert any("API 4 rows, trial 4 rows" in s for s in said) and any("rows only in the API: 0; only in the trial: 0" in s for s in said), said

    # a duplicate is counted: 2 x C1 against 1 x C1 differs
    long = "z" * 100
    api2 = tab(base[:3] + [("C9", long, "9")])
    trial2 = tab([base[0], base[2], ("C9", long, "9"), ("C8", "OCBC", "8")])
    rows, why, said = run(api2, trial2)
    assert any("rows only in the API: 1; only in the trial: 1" in s for s in said), said
    assert any("only in the API" in s and "code='C1', bank='MBB', accno='111'" in s for s in said) and any("code='C8', bank='OCBC'" in s for s in said), said
    assert why and why[0].startswith("1 of 4 rows differ (25.00%)") and compare_full.verdict(why) == "FAIL", why

    # under 1%: REVIEW (exit code 2), over: FAIL; samples are limited to 5 and cut at 80 characters
    many = [(f"C{i}", "B", str(i)) for i in range(300)]
    rows, why, said = run(tab(many), tab(many[:-1] + [("CX", long, "x")]))
    assert len(why) == 1 and why[0].startswith("REVIEW: 1 of 300 rows differ (0.33%") and compare_full.verdict(why) == "REVIEW", why
    assert any("'" + "z" * 80 + "'..." in s for s in said) and not any("z" * 81 in s for s in said)
    rows, why, said = run(tab(many), tab([("Q" + str(i), "B", "q") for i in range(300)]))
    sample = next(s for s in said if "only in the API, up to 5 of 300 distinct" in s)
    assert sample.count("code=") == 5 and compare_full.verdict(why) == "FAIL", sample

    # --api-null-ok: an API NULL matches a trial row equal in every other column, once per row
    api3 = tab([("C1", None, "1"), ("C1", None, "1"), ("C2", "B", "2")])
    trial3 = tab([("C1", "MBB", "1"), ("C1", "MBB", "1"), ("C2", "B", "2")])
    rows, why, said = run(api3, trial3)
    assert why and compare_full.verdict(why) == "FAIL"
    rows, why, said = run(api3, trial3, null_ok={"bank"})
    assert why == [] and any("API NULL (legacy import), bank: 2 API rows matched" in s for s in said), (why, said)
    rows, why, said = run(api3, tab([("C1", "MBB", "1"), ("C2", "B", "2"), ("C5", "B", "5")]), null_ok={"bank"})
    assert any("rows only in the API: 1; only in the trial: 1" in s for s in said), said  # one API NULL row matched, the other has no partner
    rows, why, said = run(api3, tab([("C1", "MBB", "9"), ("C1", "MBB", "1"), ("C2", "B", "2")]), null_ok={"bank"})
    assert any("rows only in the API: 1; only in the trial: 1" in s for s in said), "NULL is a wildcard only for the columns named; accno 1 against 9 stays a difference"

    # a column only in one file, a type that cannot be compared
    rows, why, said = run(tab(base), tab(base).append_column("zz", pa.array([1, 2, 3, 4])))
    assert any("columns only in the API file: []; only in the trial: ['zz']" in s for s in why), why
    ok = tab(base)
    bad = ok.set_column(2, "accno", pa.array(["a", "b", "c", "d"])).set_column(0, "code", pa.array([1, 2, 3, 4]))
    rows, why, said = run(bad, ok)
    assert any(x.startswith("type of code") for x in why), why

    # the whole command: a keyless table is no longer skipped; the verdict and the CSV
    st = ec.LocalStorage(tempfile.mkdtemp())
    ec.write_parquet(st, "erp_raw/customer_sdsbankacc.parquet", tab(base, _synced_at=[1, 2, 3, 4]))
    ec.write_parquet(st, "erp_raw_trial/customer_sdsbankacc.parquet", tab(base))
    a = argparse.Namespace(map=MAP_PATH, api="erp_raw", trial="erp_raw_trial", tables="customer_sdsbankacc,nope", api_null_ok="")
    here = os.getcwd()
    os.chdir(tempfile.mkdtemp())
    try:
        res = compare_full.run(a, st, say=lambda *x: None)
        assert res["customer_sdsbankacc"] == [] and res["nope"] == ["not a mapped table"], res
        ec.write_parquet(st, "erp_raw_trial/customer_sdsbankacc.parquet", tab(base[:3]))
        assert compare_full.run(a, st, say=lambda *x: None)["customer_sdsbankacc"][0].startswith("1 of 4 rows differ"), "1 of 4 rows is 25%: FAIL"
        with open("compare_customer_sdsbankacc.csv") as f:
            r = next(csv.DictReader(f))
        assert r["column"] == "(rows)" and r["kind"] == "multiset" and r["rows_differ"] == "1"
    finally:
        os.chdir(here)
    print("keyless OK: row multisets (order and carry/_synced_at/_row_hash ignored, duplicates counted), PASS / REVIEW under 1% / FAIL, --api-null-ok, 5 samples cut at 80; supplier keeps trailing spaces and has outstanding marker-blind")


# ---------------------------------------------------------------- 16. row filters (a Firebird table shared by two endpoints) and the new endpoints
def check_filters_and_new_endpoints():
    import contextlib
    import io

    new = {"supplierinvoice": "AP_PI", "supplierdebitnote": "AP_SD", "paymentvoucher": "GL_CB", "receiptvoucher": "GL_CB", "stockreceived": "ST_RC", "stocktransfer": "ST_XF"}
    lines = {"supplierinvoice": "AP_PIDTL", "supplierdebitnote": "AP_SDDTL", "paymentvoucher": "GL_CBDTL", "receiptvoucher": "GL_CBDTL", "stockreceived": "ST_RCDTL", "stocktransfer": "ST_XFDTL"}
    for ep, fb in new.items():
        h, ln = MAP[ep], MAP[f"{ep}_sdsdocdetail"]
        assert (h["firebird_table"], h["key"], h["kind"], h["marker"], h["verify"]) == (fb, "dockey", "header", "LASTMODIFIED", True), ep
        assert (ln["firebird_table"], ln["key"], ln["kind"], ln["parent"], ln["marker"], ln["verify"]) == (
            lines[ep], "dtlkey", "line", {"table": ep, "column": "dockey"}, None, True), ep
        assert ("changed" in ln["resolve"]) == (ep in ("supplierinvoice", "stocktransfer")), ep
    rules = {n: {c: r["kind"] for c, r in MAP[f"{n}_sdsdocdetail"]["resolve"].items()} for n in new}
    assert rules == {"supplierinvoice": {"changed": "const", "amountwithtax": "derive"}, "supplierdebitnote": {"amountwithtax": "derive"}, "paymentvoucher": {"amountwithtax": "derive"},
                     "receiptvoucher": {"amountwithtax": "derive"}, "stockreceived": {"sdsserialnumber": "carry", "unitcost": "carry"},
                     "stocktransfer": {"changed": "const", "amountwithtax": "derive", "companyitemcode": "carry", "sdsserialnumber": "carry", "unitcost": "carry"}}, rules
    assert MAP["supplierinvoice"]["marker_blind_columns"] == ["paymentamt"]
    assert MAP["paymentvoucher_sdsdocdetail"]["resolve"]["amountwithtax"]["derive"] == {"op": "add", "args": ["amount", "taxamt"], "null_if_zero": True}
    for ep, v in (("paymentvoucher", "PV"), ("receiptvoucher", "OR")):
        assert MAP[ep]["filter"] == {"column": "DOCTYPE", "equals": v}
        assert MAP[f"{ep}_sdsdocdetail"]["filter"] is None, "its lines are read through the filtered headers' keys"
    assert [n for n, e in MAP.items() if fb_map.filter_todo(e)] == [], "no TODO filter is left in the real map"
    todo = T.custom_map(lambda t: [t[x].update(filter={"column": "DOCTYPE", "equals": "TODO"}) for x in ("paymentvoucher", "receiptvoucher")])
    assert [n for n, e in todo.items() if fb_map.filter_todo(e)] == ["paymentvoucher", "receiptvoucher"]

    # the loader: shapes, the column must be a column of the table, a shared Firebird table needs a filter, equal real filters are refused
    def bad(edit, why):
        try:
            T.custom_map(edit)
        except fb_map.MapError as ex:
            assert why in str(ex), (why, str(ex))
        else:
            raise AssertionError(f"accepted: {why}")

    ok = T.custom_map(lambda t: (t["paymentvoucher"].update(filter={"column": "DOCTYPE", "in": ["PV", "PV2"]}), t["receiptvoucher"].update(filter={"column": "DOCTYPE", "equals": "RV"})))
    assert ok["paymentvoucher"]["filter"] == {"column": "DOCTYPE", "in": ["PV", "PV2"]} and not fb_map.filter_todo(ok["paymentvoucher"]) and not fb_map.filter_todo(ok["receiptvoucher"])
    assert not [n for n, e in ok.items() if fb_map.filter_todo(e)]
    bad(lambda t: t["paymentvoucher"].update(filter={"column": "NOPE", "equals": "PV"}), "filter column NOPE is not a column of this table")
    bad(lambda t: t["paymentvoucher"].update(filter={"column": "doctype", "equals": "PV"}), "filter must be")
    bad(lambda t: t["paymentvoucher"].update(filter={"column": "DOCTYPE"}), "filter must be")
    bad(lambda t: t["paymentvoucher"].update(filter={"column": "DOCTYPE", "equals": "PV", "in": ["PV"]}), "filter must be")
    bad(lambda t: t["paymentvoucher"].update(filter={"column": "DOCTYPE", "in": []}), "filter must be")
    bad(lambda t: t["paymentvoucher"].update(filter={"column": "DOCTYPE", "in": ["A", "A"]}), "filter must be")
    bad(lambda t: t["paymentvoucher"].update(filter={"column": "DOCTYPE", "equals": True}), "filter must be")
    bad(lambda t: t["paymentvoucher"].update(filter="DOCTYPE = PV"), "filter must be")
    bad(lambda t: t["receiptvoucher"].pop("filter"), "GL_CB is also mapped to paymentvoucher")
    bad(lambda t: (t["paymentvoucher"].update(filter={"column": "DOCTYPE", "equals": "PV"}), t["receiptvoucher"].update(filter={"column": "DOCTYPE", "equals": "PV"})), "with the same filter")
    bad(lambda t: t["stocktransfer"].update(firebird_table="ST_RC"), "ST_RC is also mapped to stockreceived")

    # fb_source: a parameterised WHERE on every read, the value never in the SQL text, TODO never read
    class Rec:
        def __init__(self):
            self.log, self.description = [], [("DOCKEY",), ("DOCTYPE",)]

        def execute(self, sql, params=()):
            self.log.append((sql, list(params)))

        def fetchall(self):
            return []

    evil = "PV' OR '1'='1"
    m = T.custom_map(lambda t: (t["paymentvoucher"].update(filter={"column": "DOCTYPE", "equals": evil}), t["receiptvoucher"].update(filter={"column": "DOCTYPE", "in": ["R1", "R2"]})))
    cur = Rec()
    se = fb_source.Session(cur)
    se.header_page(m["paymentvoucher"], None, 5)
    se.header_page(m["paymentvoucher"], 7, 5)
    se.window_page(m["paymentvoucher"], 10, 20, (11, 3), 5)
    se.dated_page(m["receiptvoucher"], dt.date(2026, 1, 1), 4, 5)
    se.lines(m["paymentvoucher_sdsdocdetail"], [1, 2, 3])
    reads = [(q, p) for q, p in cur.log if q != fb_source.BLOBS]
    assert reads == [
        ("SELECT FIRST 5 * FROM GL_CB WHERE DOCTYPE = ? ORDER BY DOCKEY", [evil]),
        ("SELECT FIRST 5 * FROM GL_CB WHERE DOCKEY > ? AND DOCTYPE = ? ORDER BY DOCKEY", [7, evil]),
        ("SELECT FIRST 5 * FROM GL_CB WHERE LASTMODIFIED >= ? AND LASTMODIFIED < ? AND (LASTMODIFIED > ? OR (LASTMODIFIED = ? AND DOCKEY > ?)) AND DOCTYPE = ? ORDER BY LASTMODIFIED, DOCKEY",
         [10, 20, 11, 11, 3, evil]),
        ("SELECT FIRST 5 * FROM GL_CB WHERE DOCDATE >= ? AND DOCKEY > ? AND DOCTYPE IN (?,?) ORDER BY DOCKEY", [dt.date(2026, 1, 1), 4, "R1", "R2"]),
        ("SELECT * FROM GL_CBDTL WHERE DOCKEY IN (?,?,?) ORDER BY DOCKEY, DTLKEY", [1, 2, 3])], reads
    assert not any(evil in q or "R1" in q for q, _ in reads), "values are parameters, never SQL text"
    for tbl in ("paymentvoucher", "receiptvoucher"):  # TODO is refused at the source too
        try:
            fb_source.Session(Rec()).header_page(todo[tbl], None, 5)
        except fb_source.Stop as ex:
            assert "still TODO" in str(ex)
        else:
            raise AssertionError("a TODO filter was read")
    # a table without a filter reads exactly as before
    cur = Rec()
    fb_source.Session(cur).header_page(MAP["salesorder"], None, 5)
    assert [q for q, _ in cur.log if q != fb_source.BLOBS] == ["SELECT FIRST 5 * FROM SL_SO ORDER BY DOCKEY"]

    # end to end on the fake Firebird: only the filtered orders are loaded, an excluded order that changes is not picked up
    w = T.World(tmap=T.custom_map(lambda t: t["salesorder"].update(filter={"column": "DOCNO", "in": ["SO-1", "SO-5"]})))
    w.run("full")
    assert sorted(r["docno"] for r in w.table()) == ["SO-1", "SO-5"] and len(w.table("salesorder_sdsdocdetail")) == 4
    w.now += dt.timedelta(minutes=5)
    w.db.execute("UPDATE SL_SO SET DOCAMT='9', LASTMODIFIED=? WHERE DOCKEY=2", (w.marker(w.now) - 10,))
    assert w.run("incremental")["upserts"] == 0, "an order outside the filter is never read"
    w.db.execute("UPDATE SL_SO SET DOCAMT='9', LASTMODIFIED=? WHERE DOCKEY=1", (w.marker(w.now) - 5,))
    assert w.run("incremental")["upserts"] == 1

    # the gate and --check-map refuse a TODO filter
    why = fb_map.gate(todo, {"paymentvoucher": fb_map.report_one(todo["paymentvoucher"], [c.upper() for c in todo["paymentvoucher"]["erp_columns"]])}, ["paymentvoucher"], set())
    assert any("filter value is still TODO" in x for x in why), why
    assert not any("TODO" in x for x in fb_map.gate(ok, {"paymentvoucher": fb_map.report_one(ok["paymentvoucher"], [c.upper() for c in ok["paymentvoucher"]["erp_columns"]])}, ["paymentvoucher"], set())), "set: no TODO reason"
    wf = T.World()
    wf.db.executescript("CREATE TABLE GL_CB (DOCKEY INTEGER, DOCTYPE TEXT); CREATE TABLE GL_CBDTL (DTLKEY INTEGER, DOCKEY INTEGER);")
    ns = argparse.Namespace(command="full", tables="paymentvoucher", accept_missing="paymentvoucher", keep_dropped=False, skip_lines="")
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = T.fs.command(ns, wf.cfg, CAT, todo, wf.src, wf.st)
    assert code == 2 and "paymentvoucher: the filter value is still TODO" in out.getvalue() and not wf.st.exists("erp_raw/paymentvoucher.parquet"), out.getvalue()

    def check_map(tmap_edit):
        doc = json.load(open(MAP_PATH))
        if tmap_edit:
            tmap_edit(doc["tables"])
        d = tempfile.mkdtemp()
        mp, cfgp = os.path.join(d, "m.json"), os.path.join(d, "site.json")
        json.dump(doc, open(mp, "w"))
        json.dump({"mapPath": mp, "firebirdHost": "h", "firebirdDatabase": "d", "readerUser": "R", "storageAccount": "a", "storageContainer": "c"}, open(cfgp, "w"))
        o = io.StringIO()
        with contextlib.redirect_stdout(o):
            c = T.fs.main(["--check-map", "--config", cfgp])
        return c, o.getvalue()

    code, text = check_map(lambda t: [t[x].update(filter={"column": "DOCTYPE", "equals": "TODO"}) for x in ("paymentvoucher", "receiptvoucher")])
    assert code == 2 and "REFUSED: the row filter of 2 tables still says TODO" in text and "paymentvoucher: GL_CB where DOCTYPE = TODO" in text, text
    assert "python fb_discover.py --config site.json --distinct GL_CB.DOCTYPE" in text, text
    code, text = check_map(None)
    assert code == 0 and "REFUSED" not in text, text
    print("filters OK: parameterised WHERE on every read, TODO refused by check-map, the gate and the source, shared tables need a filter; six new endpoints mapped")


# ---------------------------------------------------------------- 17. api_only line tables, parent.header_column (stockitem), the second batch of endpoints
def check_api_only_and_stockitem():
    import contextlib
    import io

    # the real map
    api = sorted(n for n, e in MAP.items() if e.get("api_only"))
    assert api == ["assembly_sdsserialnomaster", "customerpayment_sdsknockoff", "customerrefund_sdsknockoff", "disassembly_sdsserialnomaster",
                   "suppliercreditnote_sdsknockoff", "supplierpayment_sdsknockoff", "supplierrefund_sdsknockoff"], api
    assert all(MAP[n]["firebird_table"] is None and MAP[n]["resolve"] == {} and MAP[n]["kind"] == "line" and not MAP[n]["verify"] for n in api)
    assert "customercreditnote_sdsknockoff" not in MAP, "its header is not mapped yet"
    for ep, fb in (("customerpayment", "AR_PM"), ("customerrefund", "AR_CF"), ("supplierpayment", "AP_SP"), ("supplierrefund", "AP_SF"), ("suppliercreditnote", "AP_SC"),
                   ("assembly", "ST_AS"), ("disassembly", "ST_DS"), ("stockitem", "ST_ITEM")):
        e = MAP[ep]
        assert (e["firebird_table"], e["key"], e["kind"], e["marker"], e["verify"]) == (fb, "dockey", "header", "LASTMODIFIED", True), ep
    assert MAP["suppliercreditnote_sdsdocdetail"]["firebird_table"] == "AP_SCDTL" and MAP["suppliercreditnote_sdsdocdetail"]["resolve"]["amountwithtax"]["derive"] == {
        "op": "add", "args": ["amount", "taxamt"], "null_if_zero": True}
    for ln in ("assembly_sdsdocdetail", "disassembly_sdsdocdetail"):
        assert MAP[ln]["resolve"]["sdsserialnumber"]["kind"] == "carry" and MAP[ln]["firebird_table"] == ("ST_ASDTL" if ln.startswith("as") else "ST_DSDTL")
    item = {"sdsuom": "ST_ITEM_UOM", "sdsopeningbalance": "ST_ITEM_OB", "sdscustomerprice": "ST_ITEM_PRICE", "sdssupplierprice": "ST_ITEM_PRICE", "sdscategory": "ST_ITEM_CATEGORY",
            "sdsbom": "ST_ITEM_BOM", "sdsaltstockitem": "ST_ITEM_ALT", "sdscustomeritem": "ST_ITEM_COMPANY", "sdssupplieritem": "ST_ITEM_COMPANY", "sdsbarcode": "ST_ITEM_BARCODE"}
    for ch, fb in item.items():
        e = MAP[f"stockitem_{ch}"]
        assert e["firebird_table"] == fb and e["parent"]["table"] == "stockitem" and e["parent"]["header_column"] == "code" and e["verify"], ch
        assert e["parent"]["column"] == ("itemcode" if ch == "sdsopeningbalance" else "code"), ch
    assert {c: r["kind"] for c, r in MAP["stockitem_sdsbom"]["resolve"].items()} == {"isdefault": "carry", "refcost": "carry"}
    assert MAP["stockitem_sdsopeningbalance"]["resolve"] == {}, "no line key to carry `total` by: the loader would refuse it"
    assert [MAP[f"stockitem_{c}"]["filter"] for c in ("sdscustomerprice", "sdssupplierprice", "sdscustomeritem", "sdssupplieritem")] == [
        {"column": "TAGTYPE", "equals": "C"}, {"column": "TAGTYPE", "equals": "S"}, {"column": "CTYPE", "equals": "C"}, {"column": "CTYPE", "equals": "S"}]
    assert not [n for n, e in MAP.items() if fb_map.filter_todo(e)]

    # the loader: api_only is exactly {api_only, kind, parent: {table}}; header_column is a column of the header
    def bad(edit, why):
        try:
            T.custom_map(edit)
        except fb_map.MapError as ex:
            assert why in str(ex), (why, str(ex))
        else:
            raise AssertionError(f"accepted: {why}")

    bad(lambda t: t["customerpayment_sdsknockoff"].update(firebird_table="AR_PMKO"), "api_only must be")
    bad(lambda t: t["customerpayment_sdsknockoff"].update(api_only=False), "api_only must be")
    bad(lambda t: t["customerpayment_sdsknockoff"].update(kind="header"), "api_only must be")
    bad(lambda t: t["customerpayment_sdsknockoff"].update(parent={"table": "customerpayment", "column": "dockey"}), "api_only must be")
    bad(lambda t: t["customerpayment_sdsknockoff"].update(parent={"table": "customerrefund"}), "parent.table must be the mapped header table of this endpoint")
    bad(lambda t: t["customerpayment_sdsknockoff"].update(parent={"table": "nope"}), "parent.table must be the mapped header table")
    bad(lambda t: t.pop("customerpayment_sdsknockoff"), "its line tables ['customerpayment_sdsknockoff'] are not mapped")
    bad(lambda t: t["stockitem_sdsuom"]["parent"].update(header_column="nope"), "parent.header_column must be a column of the header table")
    bad(lambda t: t["stockitem_sdsuom"]["parent"].update(header_column="CODE"), "parent.header_column")
    bad(lambda t: t["stockitem_sdsuom"]["parent"].update(other=1), "parent takes table, column and header_column only")

    # an api_only line table: the header loads, the line table is not read, written or hashed (like --skip-lines), its file stays
    only = T.custom_map(lambda t: t.update(salesorder_sdsdocdetail={"api_only": True, "kind": "line", "parent": {"table": "salesorder"}}))
    w = T.World(tmap=only)
    ec.write_parquet(w.st, "erp_raw/salesorder_sdsdocdetail.parquet", pa.table({"dtlkey": pa.array([999], pa.int64()), "docno": pa.array(["API"])}))
    before = w.st.read("erp_raw/salesorder_sdsdocdetail.parquet")
    w.run("full")
    assert len(w.table()) == 5 and w.st.read("erp_raw/salesorder_sdsdocdetail.parquet") == before, "the API's line file is untouched"
    assert w.t.api_only == ["salesorder_sdsdocdetail"] and w.t.skipped == [] and not w.t.spec["children"]
    w.db.execute("UPDATE SL_SODTL SET QTY='99'")  # a line change is not seen by a header-only table
    w.now += dt.timedelta(minutes=5)
    assert w.run("reconcile")["upserts"] == 0
    skipped = T.World()
    skipped.t = T.fs.Table("salesorder", CAT, MAP, skipped.cfg, {"salesorder_sdsdocdetail"})
    skipped.run("full")
    assert {r["docno"]: r["_row_hash"] for r in w.table()} == {r["docno"]: r["_row_hash"] for r in skipped.table()}, "not in the row hash: the same as --skip-lines"
    w2 = T.World(tmap=only)
    ns = argparse.Namespace(command="full", tables="salesorder", accept_missing="salesorder", keep_dropped=False, skip_lines="")
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        assert T.fs.command(ns, w2.cfg, CAT, only, w2.src, w2.st) == 0
    assert "api_only line tables (map flag; stay on the API sync, not read, written or hashed): salesorder_sdsdocdetail" in out.getvalue(), out.getvalue()
    assert not any("SL_SODTL" in q for q in w2.sql), "the api_only line table was never read, not even its column list"
    said = []
    st = ec.LocalStorage(tempfile.mkdtemp())
    a = argparse.Namespace(map=MAP_PATH, api="erp_raw", trial="erp_raw_trial", tables="customerpayment_sdsknockoff", api_null_ok="")
    assert compare_full.run(a, st, say=said.append) == {} and any("api_only in the map" in x for x in said), said

    # parent.header_column: a line joins on the header's code, the header keeps its own key (dockey)
    t = fs.Table("stockitem", CAT, MAP, fs.DEFAULTS)
    hrows = [{"dockey": 1, "code": "A1  ", "description": "one"}, {"dockey": 2, "code": "B2", "description": "two"}, {"dockey": 3, "code": None, "description": "none"}]
    lrows = {"sdsuom": [{"code": "A1", "uom": "PCS", "rate": 1}, {"code": "B2  ", "uom": "BOX", "rate": 12}, {"code": "A1  ", "uom": "DZ", "rate": 12}, {"code": "ZZ", "uom": "X", "rate": 1},
                        {"code": None, "uom": "Y", "rate": 1}],
             "sdsopeningbalance": [{"dockey": 1, "itemcode": "B2", "qty": 5}, {"dockey": 2, "itemcode": "A1", "qty": 7}]}
    keys, heads, _, detail = fs.build(t, hrows, lrows, {}, {})
    assert keys == [1, 2, 3]
    assert sorted(r["uom"] for r in detail[1]["sdsuom"]) == ["DZ", "PCS"] and [r["uom"] for r in detail[2]["sdsuom"]] == ["BOX"] and detail[3]["sdsuom"] == [], "joined on code, not on dockey"
    assert [r["qty"] for r in detail[1]["sdsopeningbalance"]] == [7] and [r["qty"] for r in detail[2]["sdsopeningbalance"]] == [5], "itemcode joins to the header's code"
    assert fs.joins(MAP["stockitem_sdsuom"], hrows, [1, 2, 3]) == ["A1  ", "B2"] and fs.joins(MAP["supplierinvoice_sdsdocdetail"], hrows, [1, 2, 3]) == [1, 2, 3]

    # end to end on the fake Firebird: the lines are read by the item codes, the shared tables by their filter
    w = T.World()
    w.db.executescript("""
        CREATE TABLE ST_ITEM (DOCKEY INTEGER, CODE TEXT, DESCRIPTION TEXT, LASTMODIFIED INTEGER);
        CREATE TABLE ST_ITEM_UOM (CODE TEXT, UOM TEXT, RATE TEXT);
        CREATE TABLE ST_ITEM_OB (DOCKEY INTEGER, ITEMCODE TEXT, QTY TEXT);
        CREATE TABLE ST_ITEM_PRICE (DTLKEY INTEGER, CODE TEXT, TAGTYPE TEXT, PRICETAG TEXT);
        CREATE TABLE ST_ITEM_CATEGORY (CODE TEXT, CATEGORY TEXT);
        CREATE TABLE ST_ITEM_BOM (AUTOKEY INTEGER, CODE TEXT, SUBCODE TEXT);
        CREATE TABLE ST_ITEM_ALT (CODE TEXT, ALTCODE TEXT);
        CREATE TABLE ST_ITEM_COMPANY (CODE TEXT, COMPANY TEXT, CTYPE TEXT, DESCRIPTION TEXT);
        CREATE TABLE ST_ITEM_BARCODE (AUTOKEY INTEGER, BARCODE TEXT, CODE TEXT, UOM TEXT);
        INSERT INTO ST_ITEM_UOM VALUES ('I1', 'PCS', '1'), ('I2', 'BOX', '12');
        INSERT INTO ST_ITEM_OB VALUES (101, 'I1', '5');
        INSERT INTO ST_ITEM_PRICE VALUES (1, 'I1', 'C', '10'), (2, 'I1', 'S', '7'), (3, 'I2', 'S', '8');
        INSERT INTO ST_ITEM_COMPANY VALUES ('I1', 'ACME', 'C', 'a'), ('I2', 'VEND', 'S', 'b'), ('I2', 'ZZ', 'X', 'c');""")
    for k, code in ((1, "I1"), (2, "I2")):
        w.db.execute("INSERT INTO ST_ITEM VALUES (?,?,?,?)", (k * 1000, code, f"item {code}", w.u - 100 - k))
    w.t = fs.Table("stockitem", CAT, w.map, w.cfg)
    fs.run_full(w.t, w.src, w.st, w.cfg, w.ecfg)
    assert sorted(r["code"] for r in w.table("stockitem")) == ["I1", "I2"] and sorted(r["dockey"] for r in w.table("stockitem")) == [1000, 2000]
    assert sorted((r["code"], r["uom"]) for r in w.table("stockitem_sdsuom")) == [("I1", "PCS"), ("I2", "BOX")]
    assert [(r["itemcode"], r["_parent_key"]) for r in w.table("stockitem_sdsopeningbalance")] == [("I1", 1000)], "the line's _parent_key is the header's own key"
    assert [r["dtlkey"] for r in w.table("stockitem_sdscustomerprice")] == [1] and sorted(r["dtlkey"] for r in w.table("stockitem_sdssupplierprice")) == [2, 3]
    assert [r["company"] for r in w.table("stockitem_sdscustomeritem")] == ["ACME"] and [r["company"] for r in w.table("stockitem_sdssupplieritem")] == ["VEND"]
    print("api_only OK: seven line tables stay on the API (not read, written or hashed, file untouched); header_column joins a stock item's lines by code; filters split the shared tables")


if __name__ == "__main__":
    check_drop_and_concat()
    check_gate()
    check_full_keeps_carry()
    check_verify_rules()
    check_compare_full()
    check_compare_verdict()
    check_null_if_zero_and_changed()
    check_batch2()
    check_const_rule()
    check_geocoordinate()
    check_no_marker()
    check_trailing_space_evidence()
    check_lastmodified_proof()
    check_trim_trailing_spaces()
    check_skip_lines()
    check_customer_and_null_evidence()
    check_journal_guess()
    check_keyless_and_supplier()
    check_filters_and_new_endpoints()
    check_api_only_and_stockitem()
    print("\nresolve tools tests OK")
