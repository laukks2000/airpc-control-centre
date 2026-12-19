"""Finds the Firebird tables that probably hold the endpoints the map does not cover yet. Metadata only: table and column NAMES.

Run:  python fb_discover.py --config site.json [--out dba_request/discovered.csv]
      python fb_discover.py --config site.json --distinct GL_CB.DOCTYPE,ST_ITEM_PRICE.TAGTYPE
      python fb_discover.py --config site.json --columns AR_CN,AR_DP

One query on RDB$RELATIONS and RDB$RELATION_FIELDS (no row of any business table is read), after fb_source's usual connection checks, with the
same config, stored reader secret and allowLiveRead check as firebird_sync.py. System tables (RDB$, MON$, SEC$), SY_*, REG*, USERS_RIGHT and the
tables the map already uses are left out.

--columns TABLE[,TABLE...] prints every column name and type of those tables (RDB$RELATION_FIELDS and RDB$FIELDS: metadata only, no rows), with
the same refusals as --distinct.

--distinct TABLE.COLUMN[,TABLE.COLUMN...] is the one place that reads values: `SELECT FIRST 50 <col>, COUNT(*) FROM <table> GROUP BY <col>`, to see
what a type column holds before a map row filter is set. Never SY_*, REG*, USERS_RIGHT or a system table; at most 50 values per column. Each unmapped endpoint (and each of its line tables) is scored by how many of its API column names
(case-insensitive) a Firebird table also has. Prints the top 3 per endpoint, writes the CSV and a GRANT block for the candidates >= 60%.
"""

import argparse
import csv
import os
import sys

import erp_core as ec
import fb_map
import firebird_sync as fs
from fb_source import Source, Stop

HERE = os.path.dirname(os.path.abspath(__file__))
META = """SELECT TRIM(RF.RDB$RELATION_NAME), TRIM(RF.RDB$FIELD_NAME) FROM RDB$RELATION_FIELDS RF
    JOIN RDB$RELATIONS R ON R.RDB$RELATION_NAME = RF.RDB$RELATION_NAME
    WHERE COALESCE(R.RDB$SYSTEM_FLAG, 0) = 0 AND R.RDB$VIEW_BLR IS NULL"""
LEFT_OUT = ("RDB$", "MON$", "SEC$", "SY_", "REG")
DISTINCT_CAP = 50  # values shown per column
GRANT_AT = 60  # percent of the API columns
TOP = 5
REPORT_CACHE = "T_01_"  # SQL Account's report caches: never a candidate


def left_out(table):
    t = table.upper()
    return t.startswith(LEFT_OUT) or t == "USERS_RIGHT" or fb_map.forbidden(t) or not fb_map.IDENT.fullmatch(t)


def tables_from(rows, mapped=()):
    """{TABLE: {column, ...}} (columns lower-case) from (table, column) rows, without what is left out, the T_01_* report caches and what is mapped."""
    out = {}
    for t, c in rows:
        t = t.strip().upper()
        if not left_out(t) and not t.startswith(REPORT_CACHE) and t not in mapped:
            out.setdefault(t, set()).add(c.strip().lower())
    return out


def units(catalog, tmap):
    """[(name, kind, [API column names])]: each unmapped endpoint, and each of its line tables."""
    out = []
    for s in catalog.values():
        if s["table"] in tmap:
            continue
        out.append((s["table"], s["kind"], [c["name"] for c in s["columns"]]))
        out += [(c["table"], "line", [x["name"] for x in c["columns"]]) for c in s["children"].values()]
    return out


def score(api_cols, fb_tables):
    """Top candidates: [(table, overlap, percent, [API columns with no match])], best first."""
    want = {c.lower() for c in api_cols}
    ranked = sorted(((len(want & cols), t) for t, cols in fb_tables.items() if want & cols), key=lambda x: (-x[0], x[1]))[:TOP]
    return [(t, n, round(100 * n / len(want)), sorted(want - fb_tables[t])) for n, t in ranked]


def discover(rows, catalog, tmap):
    """(csv rows, grant text, lines to print)."""
    fb = tables_from(rows, {e["firebird_table"] for e in tmap.values()})
    csv_rows, say, grant = [], [], set()
    for name, kind, cols in units(catalog, tmap):
        top = score(cols, fb)
        say.append(f"{name} ({kind}, {len(cols)} API columns): " + ("; ".join(f"{t} {n}/{len(cols)} = {p}%" for t, n, p, _ in top) or "no candidate"))
        if top:
            say.append(f"   API columns with no match in {top[0][0]}: {', '.join(top[0][3]) or 'none'}")
        for rank, (t, n, p, miss) in enumerate(top, 1):
            csv_rows.append([name, kind, rank, t, n, len(cols), p, " ".join(miss)])
            if p >= GRANT_AT:
                grant.add(t)
    block = "\n".join([*(f"GRANT SELECT ON {t} TO AIRPC_READ;" for t in sorted(grant)), "COMMIT;"])
    return csv_rows, block, say


def parse_distinct(text):
    """[(TABLE, COLUMN)] from "T.C,T.C", every name a plain Firebird name and no table that is left out. Raises ValueError."""
    out = []
    for part in (x.strip() for x in text.split(",") if x.strip()):
        t, _, c = part.upper().partition(".")
        if not (fb_map.IDENT.fullmatch(t) and fb_map.IDENT.fullmatch(c)):
            raise ValueError(f"{part!r}: expected TABLE.COLUMN, plain upper-case Firebird names")
        if left_out(t):
            raise ValueError(f"{t}: a system, SY_*, REG* or user-rights table is never read")
        out.append((t, c))
    if not out:
        raise ValueError("--distinct needs at least one TABLE.COLUMN")
    return out


def distinct(cur, specs, say):
    """One query per TABLE.COLUMN: its values and how often each occurs, the most frequent first, DISTINCT_CAP at most."""
    for t, c in specs:
        say(f"{t}.{c}:")
        try:
            cur.execute(f"SELECT FIRST {DISTINCT_CAP} {c}, COUNT(*) FROM {t} GROUP BY {c} ORDER BY 2 DESC")
            rows = cur.fetchall()
        except Exception as ex:  # noqa: BLE001 - one wrong name must not hide the others; the message is the driver's, never a credential
            say(f"   not read: {type(ex).__name__}: {str(ex)[:200]}")
            continue
        say("   " + ("; ".join(f"{v!r} x{n:,}" for v, n in rows) or "no rows") + (f"   (capped at {DISTINCT_CAP} values)" if len(rows) >= DISTINCT_CAP else ""))


COLUMNS = """SELECT TRIM(RF.RDB$FIELD_NAME), F.RDB$FIELD_TYPE, F.RDB$FIELD_SUB_TYPE, F.RDB$FIELD_PRECISION, F.RDB$FIELD_SCALE, F.RDB$CHARACTER_LENGTH
    FROM RDB$RELATION_FIELDS RF JOIN RDB$FIELDS F ON F.RDB$FIELD_NAME = RF.RDB$FIELD_SOURCE
    WHERE TRIM(RF.RDB$RELATION_NAME) = ? ORDER BY RF.RDB$FIELD_POSITION"""
TYPES = {7: "SMALLINT", 8: "INTEGER", 10: "FLOAT", 12: "DATE", 13: "TIME", 16: "BIGINT", 23: "BOOLEAN", 27: "DOUBLE PRECISION", 35: "TIMESTAMP"}


def type_name(code, sub, precision, scale, chars):
    """Firebird's own type name from the RDB$FIELDS codes (a NUMERIC/DECIMAL is stored as an integer type with a scale)."""
    if code in (14, 37):
        return f"{'CHAR' if code == 14 else 'VARCHAR'}({chars})"
    if code == 261:
        return f"BLOB SUB_TYPE {sub}"
    if code in (7, 8, 16, 27) and sub in (1, 2):
        return f"{'NUMERIC' if sub == 1 else 'DECIMAL'}({precision},{-(scale or 0)})"
    return TYPES.get(code, f"TYPE {code}")


def parse_tables(text):
    """[TABLE] from "T,T", each a plain Firebird name and not a table that is left out. Raises ValueError."""
    out = []
    for t in (x.strip().upper() for x in text.split(",") if x.strip()):
        if not fb_map.IDENT.fullmatch(t):
            raise ValueError(f"{t!r}: expected a plain upper-case Firebird table name")
        if left_out(t):
            raise ValueError(f"{t}: a system, SY_*, REG* or user-rights table is never read")
        out.append(t)
    if not out:
        raise ValueError("--columns needs at least one table")
    return out


def columns(cur, tables, say):
    """Metadata only: every column name and type of each table, in the table's own order."""
    for t in tables:
        cur.execute(COLUMNS, [t])
        rows = cur.fetchall()
        say(f"{t}: {len(rows)} columns" if rows else f"{t}: no such table, or no column visible")
        for name, code, sub, prec, scale, chars in rows:
            say(f"   {name.strip()} {type_name(code, sub, prec, scale, chars)}")


def main(argv=None, opener=None):
    p = argparse.ArgumentParser(description="Suggest Firebird tables for the endpoints the map lacks. Reads metadata only.", allow_abbrev=False)
    p.add_argument("--config", default=os.path.join(HERE, "site.json"), help="site.json (default: next to this file)")
    p.add_argument("--out", default=os.path.join(HERE, "dba_request", "discovered.csv"), help="where to write the CSV")
    p.add_argument("--distinct", default="", metavar="TABLE.COLUMN[,TABLE.COLUMN]",
                   help="instead of the discovery: the values of these columns and how often each occurs (at most 50), to set a map row filter")
    p.add_argument("--columns", default="", metavar="TABLE[,TABLE]",
                   help="instead of the discovery: every column name and type of these tables (metadata only)")
    a = p.parse_args(argv)
    if a.distinct and a.columns:
        sys.exit("give --distinct or --columns, not both")
    try:
        specs = parse_distinct(a.distinct) if a.distinct else None
        names = parse_tables(a.columns) if a.columns else None
    except ValueError as ex:
        sys.exit(f"{'--distinct' if a.distinct else '--columns'}: {ex}")
    cfg = fs.load_config(a.config)
    if cfg["allowLiveRead"] is not True:
        sys.exit("allowLiveRead is not true in the config: this computer is not cleared to read Firebird.")
    if specs or names:
        src = None
        try:
            src = Source(cfg, opener)
            with src.session() as s:
                (distinct(s.cur, specs, print) if specs else columns(s.cur, names, print))
        except Stop as ex:
            sys.exit(f"STOPPED: {ex}")
        finally:
            if src:
                src.close()
        return 0
    catalog = ec.load_catalog()
    tmap = fb_map.load_map(cfg["mapPath"], catalog)
    src = None
    try:
        src = Source(cfg, opener)
        with src.session() as s:
            s.cur.execute(META)
            rows = s.cur.fetchall()
    except Stop as ex:
        sys.exit(f"STOPPED: {ex}")
    finally:
        if src:
            src.close()
    csv_rows, block, say = discover(rows, catalog, tmap)
    print("\n".join(say))
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["endpoint_or_line_table", "kind", "rank", "firebird_table", "overlap", "api_columns", "percent", "api_columns_without_match"])
        w.writerows(csv_rows)
    print(f"\nwrote {a.out}: {len(csv_rows)} candidates\n\n{block}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
