"""Table map: erp_raw table -> Firebird table. Loader with validation, and the --map-report / full-load gate.

Only tables named in firebird_map.json are ever read (allowlist). Nothing here connects to anything.
"""

import json
import re

IDENT = re.compile(r"[A-Z][A-Z0-9_$]{0,30}")  # Firebird names: upper case, as the pilot's login check
LOWER = re.compile(r"[a-z][a-z0-9_]{0,63}")  # erp_raw column names
NEVER = {"SY_USER", "SY_PASSKEY", "SY_TOKEN", "SY_SESSION", "REGUSER", "USERS_RIGHT"}  # users, passwords, tokens
KINDS = ("header", "master", "line")


class MapError(Exception):
    pass


def catalog_tables(catalog):
    """{erp_raw table: (endpoint, columns, key)} for headers and lines. Lines get the header's key."""
    out = {}
    for e, s in catalog.items():
        if s["kind"] == "report":
            continue
        out[s["table"]] = (e, [c["name"] for c in s["columns"]], s["key"])
        for c in s["children"].values():
            out[c["table"]] = (e, [x["name"] for x in c["columns"]], s["key"])
    return out


def forbidden(name):
    n = name.upper()
    return n in NEVER or n.startswith(("SY_", "REG"))


def load_map(path, catalog):
    """The validated map: {erp_raw table: entry}. Raises MapError naming the first problem."""
    with open(path) as f:
        text = f.read()
    hits = sorted({t for t in NEVER if re.search(rf"\b{t}\b", text, re.IGNORECASE)})
    if hits:
        raise MapError(f"the map names {hits}: user, password and session tables are never read")
    tables = json.loads(text).get("tables") or {}
    known = catalog_tables(catalog)
    out, seen = {}, {}
    for name, e in tables.items():
        def bad(why, name=name):
            raise MapError(f"{name}: {why}")

        if name not in known:
            bad("not an erp_raw table in erp_catalog.json")
        fb = e.get("firebird_table", "")
        if not IDENT.fullmatch(fb):
            bad(f"firebird_table {fb!r} is not a plain upper-case Firebird name")
        if forbidden(fb):
            bad(f"{fb} is a system, user or registration table: never read")
        if fb in seen:
            bad(f"{fb} is also mapped to {seen[fb]}")
        seen[fb] = name
        if e.get("kind") not in KINDS:
            bad(f"kind must be one of {KINDS}")
        if e.get("marker") not in (None, "LASTMODIFIED"):
            bad("marker must be LASTMODIFIED or null")
        endpoint, cols, key = known[name]
        if e["kind"] == "line":
            p = e.get("parent") or {}
            if p.get("table") not in tables or tables[p["table"]].get("kind") == "line":
                bad("a line table needs parent.table: a mapped header table")
            if known[p["table"]][0] != endpoint or not LOWER.fullmatch(p.get("column", "")):
                bad("parent.table is not this table's header, or parent.column is not a column name")
            if e.get("marker"):
                bad("a line table has no marker: its lines are re-read with their header")
        else:
            if e.get("parent"):
                bad("only a line table has a parent")
            if e.get("key") != key or name != catalog[endpoint]["table"]:
                bad(f"key must be the catalog key {key!r} of a header table")
        if e.get("key") is not None and not LOWER.fullmatch(e["key"]):
            bad("key is not a column name")
        ren, drop = e.get("renames", {}), e.get("drop", [])
        if not all(IDENT.fullmatch(k) and LOWER.fullmatch(v) for k, v in ren.items()) or not all(
            IDENT.fullmatch(c) for c in drop
        ):
            bad("renames must be {FIREBIRD_NAME: erp_raw_name} and drop a list of FIREBIRD_NAMEs")
        if e.get("date_column") and (e["kind"] == "line" or e["date_column"] not in cols):
            bad("date_column must be a date column of a header table")
        out[name] = {**e, "renames": ren, "drop": drop, "verify": bool(e.get("verify")), "endpoint": endpoint,
                     "erp_columns": cols}
    for name, e in out.items():  # merge() drops the lines of a changed header from every child table: all must be fed
        if e["kind"] != "line":
            kids = [c["table"] for c in catalog[e["endpoint"]]["children"].values()]
            missing = [c for c in kids if c not in out]
            if missing:
                raise MapError(f"{name}: its line tables {missing} are not mapped, so its lines would be lost")
    return out


def fb_column(entry, erp_name):
    """The Firebird column behind an erp_raw column (default: the same name, upper case)."""
    back = {v: k for k, v in entry["renames"].items()}
    return back.get(erp_name, erp_name.upper())


def erp_column(entry, fb_name):
    return entry["renames"].get(fb_name, fb_name.lower())


def endpoints(tmap):
    """{endpoint: header table} for every mapped header (load_map made sure its lines are mapped too)."""
    return {e["endpoint"]: n for n, e in tmap.items() if e["kind"] != "line"}


def report_one(entry, fb_columns):
    """What differs between erp_raw's columns and the Firebird table's, for one table."""
    got = {erp_column(entry, c) for c in fb_columns if c not in entry["drop"]}
    want = {c for c in entry["erp_columns"] if not c.startswith("_")}
    problems = []
    need = [("marker", entry["marker"]), ("key", entry["key"] and fb_column(entry, entry["key"]))]
    need.append(("parent column", entry["kind"] == "line" and fb_column(entry, entry["parent"]["column"]) or None))
    for what, col in need:
        if col and erp_column(entry, col) not in got:
            problems.append(f"{what} column {col} not found in Firebird")
    return {"missing": sorted(want - got), "extra": sorted(got - want), "problems": problems}


def format_report(name, entry, r):
    head = f"{name}  <-  {entry['firebird_table']}  ({entry['kind']}, marker={entry['marker'] or '-'}"
    out = [head + (", VERIFY)" if entry["verify"] else ")")]
    if r["missing"]:
        out.append(f"    in erp_raw, not in Firebird (NULL on updated rows): {', '.join(r['missing'])}")
    if r["extra"]:
        out.append(f"    in Firebird, not in erp_raw (added as new columns): {', '.join(r['extra'])}")
    out += [f"    PROBLEM: {p}" for p in r["problems"]]
    if len(out) == 1:
        out[0] += "  -> identical columns"
    return "\n".join(out)


def gate(tmap, reports, tables, accept):
    """Reasons a full load must not start (empty list = go). `reports` = {table: report_one(...)}."""
    why = []
    for t in tables:
        e, r = tmap[t], reports[t]
        if e["verify"]:
            why.append(f"{t}: marked verify in the map. Check it with the DBA, then remove the flag")
        why += [f"{t}: {p}" for p in r["problems"]]
        if r["missing"] and t not in accept:
            why.append(f"{t}: {len(r['missing'])} erp_raw columns missing in Firebird. Read the report, then --accept-missing {t}")
    return why
