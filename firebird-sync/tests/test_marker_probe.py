"""Offline check of marker_probe.py with a fake Firebird connection (no Firebird, ERP, Azure or Databricks).

Run:  uv run --no-project --with pyarrow --with requests python tests/test_marker_probe.py
"""

import contextlib
import datetime as dt
import io
import json
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
import marker_probe

DB = r"C:\Test\Company\TEST.FDB"
CHECK = ("PROBE_READER", "NONE", "TRUE", DB, "TCPv4", "TRUE")


class Cursor:
    def __init__(self, log, head, lines):
        self.log, self.head, self.lines, self.description, self.rows = log, head, lines, None, []

    def execute(self, sql, params=()):
        self.log.append((sql, list(params)))
        if "RDB$GET_CONTEXT" in sql:
            self.description, self.rows = [("A",)] * 6, [CHECK]
            return
        table = {"SL_SO": self.head, "SL_SODTL": self.lines}[sql.split("FROM ")[1].split()[0]]
        cols, rows = table
        self.description, self.rows = [(c,) for c in cols], [r for r in rows if r[cols.index(sql.split("WHERE ")[1].split()[0])] == params[0]]

    def fetchone(self):
        return self.rows[0]

    def fetchall(self):
        return self.rows

    def close(self):
        pass


class Con:
    def __init__(self, cur, log):
        self.cur, self.log = cur, log

    def begin(self, params):
        self.log.append(("BEGIN", params))

    def cursor(self):
        return self.cur

    def rollback(self):
        self.log.append(("ROLLBACK", None))

    def close(self):
        self.log.append(("CLOSE", None))


def run(head, lines, docno, allow=True, extra=None):
    log, out = [], io.StringIO()
    with tempfile.TemporaryDirectory() as d:
        cfg = os.path.join(d, "site.json")
        with open(cfg, "w") as f:
            json.dump({"firebirdHost": "h", "firebirdDatabase": DB, "readerUser": "PROBE_READER", "storageAccount": "x", "storageContainer": "y",
                       "allowLiveRead": allow, **(extra or {})}, f)
        with contextlib.redirect_stdout(out):
            try:
                code = marker_probe.main(["--config", cfg, "--docno", docno], opener=lambda: (Con(Cursor(log, head, lines), log), "tpb"))
            except SystemExit as ex:
                code = ex.code
    return code, out.getvalue(), log


def main():
    sec = 1_767_225_600  # 2026-01-01 00:00:00 UTC
    head = (["DOCKEY", "DOCNO", "UPDATECOUNT", "LASTMODIFIED"], [(7, "SO-001", 3, sec), (8, "SO-002", 1, None)])
    lines = (["DTLKEY", "DOCKEY", "QTY"], [(70, 7, 1), (71, 7, 2)])
    code, out, log = run(head, lines, "SO-001")
    assert code == 0, out
    for want in ("local PC time now:", "DOCKEY: 7", "DOCNO: 'SO-001'", "UPDATECOUNT: 3", f"LASTMODIFIED raw: {sec}",
                 "as Unix seconds, UTC: 2026-01-01 00:00:00.000+00:00", "as Unix seconds, shown at UTC+8: 2026-01-01 08:00:00.000+08:00",
                 "as Unix milliseconds, UTC: 1970-01-21 10:53:45.600+00:00",
                 "SL_SODTL lines of DOCKEY 7: 2; no marker on lines", "DTLKEY 70", "DTLKEY 71"):
        assert want in out, (want, out)
    assert "LASTMODIFIED, " not in out
    sqls = [s for s, _ in log if s not in ("BEGIN", "ROLLBACK", "CLOSE")]
    assert all(s.lstrip().upper().startswith("SELECT") for s in sqls) and len(sqls) == 3, sqls  # the connection check + the two reads
    assert ("SELECT * FROM SL_SO WHERE DOCNO = ?", ["SO-001"]) in log and ("SELECT * FROM SL_SODTL WHERE DOCKEY = ?", [7]) in log
    assert [s for s, _ in log][0] == "BEGIN" and [s for s, _ in log][-2:] == ["ROLLBACK", "CLOSE"], "read-only transaction, rolled back, closed"

    # the line table has markers: each line's values are shown
    lines2 = (["DTLKEY", "DOCKEY", "LASTMODIFIED", "UPDATECOUNT"], [(70, 7, sec * 1000, 2)])
    _, out, _ = run(head, lines2, "SO-001")
    assert f"DTLKEY 70, LASTMODIFIED {sec * 1000}, UPDATECOUNT 2" in out and "no marker on lines" not in out, out

    # a NULL marker, a datetime marker, an unknown DOCNO
    _, out, _ = run(head, lines, "SO-002")
    assert "LASTMODIFIED raw: None" in out and "not decoded" in out and "SL_SODTL lines of DOCKEY 8: 0" in out, out
    head3 = (["DOCKEY", "DOCNO", "UPDATECOUNT", "LASTMODIFIED"], [(9, "SO-003", 0, dt.datetime(2026, 1, 1))])
    _, out, _ = run(head3, lines, "SO-003")
    assert "not decoded" in out
    code, out, _ = run(head, lines, "NOPE")
    assert code == 1 and "no row with DOCNO 'NOPE'" in out

    # allowLiveRead false: stops before any connection
    code, out, log = run(head, lines, "SO-001", allow=False)
    assert isinstance(code, str) and "allowLiveRead is not true" in code and log == []
    # the reader login check of fb_source still applies
    code, out, log = run(head, lines, "SO-001", extra={"readerUser": "SYSDBA"})
    assert isinstance(code, str) and code.startswith("STOPPED: Use the dedicated, non-admin") and log == [], code
    print("marker_probe tests OK: one document, three decodings, lines with and without markers, SELECT only, allowLiveRead refused")


if __name__ == "__main__":
    main()
