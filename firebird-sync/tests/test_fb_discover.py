"""Offline check of fb_discover.py with fake Firebird metadata (no Firebird, ERP, Azure or Databricks).

Run:  uv run --no-project --with pyarrow --with requests python tests/test_fb_discover.py
"""

import contextlib
import csv
import io
import json
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
import erp_core as ec
import fb_discover
import fb_map

DB = r"C:\Test\Company\TEST.FDB"
CAT = ec.load_catalog()
MAP = fb_map.load_map(os.path.join(HERE, "..", "firebird_map.json"), CAT)


class Cursor:
    def __init__(self, log, meta, groups=None):
        self.log, self.meta, self.groups, self.rows = log, meta, groups or {}, []

    def execute(self, sql, params=()):
        self.log.append(sql)
        if "BADCOL" in sql:
            raise RuntimeError("Column unknown BADCOL")
        self.rows = ([("PROBE_READER", "NONE", "TRUE", DB, "TCPv4", "TRUE")] if "RDB$GET_CONTEXT" in sql
                     else self.groups.get(sql.split(" FROM ")[1].split()[0], []) if "GROUP BY" in sql else self.meta)

    def fetchone(self):
        return self.rows[0]

    def fetchall(self):
        return self.rows

    def close(self):
        pass


class Con:
    def __init__(self, cur):
        self.cur = cur

    def begin(self, params):
        pass

    def cursor(self):
        return self.cur

    def rollback(self):
        pass

    def close(self):
        pass


def table(name, cols):
    return [(name, c.upper()) for c in cols]


def main():
    ep = CAT["customerpayment"]
    assert ep["table"] not in MAP
    cols = [c["name"] for c in ep["columns"]]
    line = next(iter(ep["children"].values()))
    lcols = [c["name"] for c in line["columns"]]
    third = cols[: len(cols) // 3]
    meta = (table("AR_PAYMENT", cols) + table("AR_PAYMENT_OLD", cols[:-3]) + table("AR_PMT_X", cols[: len(cols) // 2])
            + table("AR_NOISE", third) + table("AR_PAYDTL", lcols)
            + table("SY_AUDIT", cols) + table("REGUSER", cols) + table("USERS_RIGHT", cols) + table("MON$STATEMENTS", cols)
            + table("RDB$FIELDS", cols) + table("SEC$USERS", cols) + table("SL_SO", cols)  # left out; SL_SO is mapped already
            + [("AR_PAYMENT", c.upper()) for c in cols[:2]])  # a repeated pair counts once

    sql_log = []
    with tempfile.TemporaryDirectory() as d:
        cfg, out = os.path.join(d, "site.json"), os.path.join(d, "x", "discovered.csv")
        json.dump({"firebirdHost": "h", "firebirdDatabase": DB, "readerUser": "PROBE_READER", "storageAccount": "x", "storageContainer": "y",
                   "mapPath": os.path.join(HERE, "..", "firebird_map.json"), "allowLiveRead": True}, open(cfg, "w"))
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            assert fb_discover.main(["--config", cfg, "--out", out], opener=lambda: (Con(Cursor(sql_log, meta)), "tpb")) == 0
        text = buf.getvalue()
        rows = list(csv.DictReader(open(out)))

        # metadata only: the checks and one query on the RDB$ tables, no business table
        reads = [s for s in sql_log if "RDB$GET_CONTEXT" not in s]
        assert len(reads) == 1 and "RDB$RELATION_FIELDS" in reads[0] and "RDB$RELATIONS" in reads[0] and "FROM AR_" not in reads[0]
        assert all(s.lstrip().upper().startswith("SELECT") for s in sql_log)

        mine = [r for r in rows if r["endpoint_or_line_table"] == ep["table"]]
        assert [r["firebird_table"] for r in mine] == ["AR_PAYMENT", "AR_PAYMENT_OLD", "AR_PMT_X"], mine  # best first, top 3
        assert [int(r["overlap"]) for r in mine] == [len(cols), len(cols) - 3, len(cols) // 2]
        assert [int(r["percent"]) for r in mine] == [100, round(100 * (len(cols) - 3) / len(cols)), round(100 * (len(cols) // 2) / len(cols))]
        assert mine[0]["api_columns_without_match"] == "" and mine[1]["api_columns_without_match"].split() == sorted(cols[-3:])
        assert f"{ep['table']} (document, {len(cols)} API columns): AR_PAYMENT {len(cols)}/{len(cols)} = 100%" in text
        assert any(r["endpoint_or_line_table"] == line["table"] and r["firebird_table"] == "AR_PAYDTL" and r["kind"] == "line" for r in rows)
        bad = {"SY_AUDIT", "REGUSER", "USERS_RIGHT", "MON$STATEMENTS", "RDB$FIELDS", "SEC$USERS", "SL_SO"}
        assert not bad & {r["firebird_table"] for r in rows} and not any(b in text for b in bad - {"SL_SO"}), "left-out tables never appear"
        assert "SL_SO" not in text, "an already mapped table is not offered again"

        # the GRANT block: candidates >= 60% only, each once, COMMIT last
        block = text[text.index("GRANT"):].strip().splitlines()
        assert block[-1] == "COMMIT;" and all(b.startswith("GRANT SELECT ON ") and b.endswith(" TO AIRPC_READ;") for b in block[:-1])
        granted = {b.split()[3] for b in block[:-1]}
        assert {"AR_PAYMENT", "AR_PAYMENT_OLD", "AR_PAYDTL"} <= granted and not granted & {"AR_PMT_X", "AR_NOISE"}, granted
        assert len(block[:-1]) == len(granted)

    # allowLiveRead false: no connection at all
    sql_log.clear()
    with tempfile.TemporaryDirectory() as d:
        cfg = os.path.join(d, "site.json")
        json.dump({"firebirdHost": "h", "firebirdDatabase": DB, "readerUser": "PROBE_READER", "storageAccount": "x", "storageContainer": "y"}, open(cfg, "w"))
        try:
            fb_discover.main(["--config", cfg], opener=lambda: (Con(Cursor(sql_log, [])), "tpb"))
            raise AssertionError("ran without allowLiveRead")
        except SystemExit as e:
            assert "allowLiveRead is not true" in str(e) and sql_log == []
    # --distinct: one grouped SELECT per TABLE.COLUMN, 50 at most, never a table that is left out
    def distinct(*args, allow=True, groups=None):
        log, out = [], io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            cfg = os.path.join(d, "site.json")
            json.dump({"firebirdHost": "h", "firebirdDatabase": DB, "readerUser": "PROBE_READER", "storageAccount": "x", "storageContainer": "y",
                       "allowLiveRead": allow}, open(cfg, "w"))
            with contextlib.redirect_stdout(out):
                try:
                    code = fb_discover.main(["--config", cfg, "--distinct", *args], opener=lambda: (Con(Cursor(log, [], groups)), "tpb"))
                except SystemExit as e:
                    code = e.code
        return code, out.getvalue(), [q for q in log if "RDB$GET_CONTEXT" not in q]

    many = [(f"V{i}", 100 - i) for i in range(50)]
    code, text, reads = distinct("gl_cb.doctype, ST_ITEM_PRICE.BADCOL,ST_ITEM_COMPANY.CTYPE", groups={"GL_CB": [("PV", 90), ("OR", 7)], "ST_ITEM_COMPANY": many})
    assert code == 0 and reads == ["SELECT FIRST 50 DOCTYPE, COUNT(*) FROM GL_CB GROUP BY DOCTYPE ORDER BY 2 DESC",
                                   "SELECT FIRST 50 BADCOL, COUNT(*) FROM ST_ITEM_PRICE GROUP BY BADCOL ORDER BY 2 DESC",
                                   "SELECT FIRST 50 CTYPE, COUNT(*) FROM ST_ITEM_COMPANY GROUP BY CTYPE ORDER BY 2 DESC"], reads
    assert "GL_CB.DOCTYPE:\n   'PV' x90; 'OR' x7\n" in text and "not read: RuntimeError: Column unknown BADCOL" in text and "(capped at 50 values)" in text, text
    assert "GRANT" not in text, "the discovery did not run"
    for bad in ("SY_USER.CODE", "REGUSER.X", "USERS_RIGHT.X", "RDB$FIELDS.X", "MON$STATEMENTS.X", "SEC$USERS.X", "GL_CB", "GL_CB.DOC TYPE", "GL_CB.A;DROP TABLE X", "SL_SO.A,SY_TOKEN.B"):
        code, text, reads = distinct(bad)
        assert isinstance(code, str) and code.startswith("--distinct:") and reads == [], (bad, code)
    code, text, reads = distinct("GL_CB.DOCTYPE", allow=False)
    assert isinstance(code, str) and "allowLiveRead is not true" in code and reads == []
    assert fb_discover.left_out("sy_user") and not fb_discover.left_out("AR_PAYMENT")
    print("fb_discover tests OK: metadata query only, top 3 by overlap, left-out and mapped tables never offered, GRANT >= 60% then COMMIT, allowLiveRead required")


if __name__ == "__main__":
    main()
