"""Table map: erp_raw table -> Firebird table. Loader with validation, and the --map-report / full-load gate.

Only tables named in firebird_map.json are ever read (allowlist). Nothing here connects to anything.
"""

import decimal
import json
import re

IDENT = re.compile(r"[A-Z][A-Z0-9_$]{0,30}")  # Firebird names: upper case, as the pilot's login check
LOWER = re.compile(r"[a-z][a-z0-9_]{0,63}")  # erp_raw column names
NEVER = {"SY_USER", "SY_PASSKEY", "SY_TOKEN", "SY_SESSION", "REGUSER", "USERS_RIGHT"}  # users, passwords, tokens
KINDS = ("header", "master", "line")
RULES = ("drop", "derive", "lookup", "api", "carry", "const")  # what to do with an erp_raw column Firebird does not have
OPS = {"add", "sub", "mul", "coalesce", "concat"}  # concat also takes "sep"
UNWRITTEN = ("drop", "api", "carry")  # never written by a Firebird run, so never in the row hash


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


def _rule(col, r, cols, bad):
    """One resolve rule, checked. Returns {"kind": ..., <kind>: value, "verify": bool}."""
    kinds = [k for k in RULES if k in r]
    if len(kinds) != 1 or set(r) - set(RULES) - {"verify"}:
        bad(f"resolve.{col}: exactly one of {RULES} (and optionally verify)")
    k, v = kinds[0], r[kinds[0]]
    if k in UNWRITTEN and v is not True:
        bad(f"resolve.{col}.{k} must be true")
    if k == "derive":
        ok = isinstance(v, dict) and v.get("op") in OPS and isinstance(v.get("args"), list)
        ok = ok and len(v["args"]) >= (1 if v["op"] == "coalesce" else 2)
        ok = ok and set(v) <= {"op", "args", "null_if_zero"} | ({"sep"} if v["op"] == "concat" else set())
        ok = ok and isinstance(v.get("sep", ""), str) and isinstance(v.get("null_if_zero", False), bool)
        ok = ok and not (v.get("null_if_zero") and v["op"] in ("concat", "coalesce"))
        if not ok:
            bad(f"resolve.{col}.derive must be {{op: one of {sorted(OPS)}, args: [column or number, ...]}} (concat: + optional sep)")
        for a in v["args"]:
            if isinstance(a, bool) or not (isinstance(a, (int, float)) or (isinstance(a, str) and a in cols and a != col)):
                bad(f"resolve.{col}.derive: {a!r} is neither a column of this table nor a number")
    if k == "const" and not isinstance(v, str):
        bad(f"resolve.{col}.const must be a string, written as it is on every row (e.g. {{\"const\": \"false\"}})")
    if k == "lookup":
        m = v.get("match") if isinstance(v, dict) else None
        ok = isinstance(m, dict) and m and set(v) == {"firebird_table", "match", "value"}
        ok = ok and IDENT.fullmatch(str(v.get("firebird_table"))) and IDENT.fullmatch(str(v.get("value")))
        ok = ok and all(IDENT.fullmatch(a) and b in cols for a, b in m.items())
        if not ok:
            bad(f"resolve.{col}.lookup must be {{firebird_table: T, match: {{T_COL: erp_column}}, value: T_COL}}")
        if forbidden(v["firebird_table"]):
            bad(f"resolve.{col}.lookup reads {v['firebird_table']}: a system, user or registration table, never read")
    return {"kind": k, k: v, "verify": bool(r.get("verify"))}


def _resolve(e, cols, inputs, bad):
    """`inputs` = erp_raw names of Firebird-only columns the map drops: a derive may read them, nothing else may."""
    out = {}
    protected = {e.get("key"), (e.get("parent") or {}).get("column")}
    for col, r in (e.get("resolve") or {}).items():
        if not LOWER.fullmatch(col) or col.startswith("_") or col in protected:
            bad(f"resolve.{col}: not a plain column name (or it is the key or parent column)")
        out[col] = _rule(col, r, cols | inputs, bad)
        if out[col]["kind"] in ("derive", "lookup") and col not in cols:  # needs the catalog's type (a const may add a column)
            bad(f"resolve.{col}: derive and lookup fill a column of erp_catalog.json; {col} is not one")
    for col, r in out.items():  # a rule may read plain columns only, not another rule's result
        refs = (r["derive"]["args"] if r["kind"] == "derive" else r["lookup"]["match"].values() if r["kind"] == "lookup" else [])
        if any(a in out for a in refs if isinstance(a, str)):
            bad(f"resolve.{col} reads a column that has a rule of its own")
    return out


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
        if "api_only" in e:  # a line table that stays on the API sync: not read, written or hashed; it only lets its header load
            par = e.get("parent")
            if e["api_only"] is not True or set(e) != {"api_only", "kind", "parent"} or e["kind"] != "line" or not isinstance(par, dict) or set(par) != {"table"}:
                bad('api_only must be {"api_only": true, "kind": "line", "parent": {"table": <its header>}} and nothing else')
            if par["table"] not in tables or tables[par["table"]].get("kind") == "line" or known[par["table"]][0] != known[name][0]:
                bad("api_only: parent.table must be the mapped header table of this endpoint")
            out[name] = {**e, "firebird_table": None, "key": None, "marker": None, "api_only": True, "verify": False, "resolve": {}, "drop": [], "renames": {}, "filter": None,
                         "trim_trailing_spaces": True, "endpoint": known[name][0], "erp_columns": known[name][1], "hidden": frozenset(), "unwritten": frozenset(),
                         "parent": {"table": par["table"], "column": None}}
            continue
        fb = e.get("firebird_table", "")
        if not IDENT.fullmatch(fb):
            bad(f"firebird_table {fb!r} is not a plain upper-case Firebird name")
        if forbidden(fb):
            bad(f"{fb} is a system, user or registration table: never read")
        if fb in seen:
            def picks(x):  # a header or master picks its rows with its own filter; a line table is read through its parent's keys
                return bool(x.get("filter")) or (x.get("kind") == "line" and bool(tables.get((x.get("parent") or {}).get("table"), {}).get("filter")))

            if not (picks(e) and picks(tables[seen[fb]])):
                bad(f"{fb} is also mapped to {seen[fb]} (a Firebird table shared by two endpoints needs a filter on the header, or on the table itself)")
            if e.get("filter") and e["filter"] == tables[seen[fb]].get("filter") and not filter_todo(e):
                bad(f"{fb} is also mapped to {seen[fb]} with the same filter: the two would read the same rows")
        seen.setdefault(fb, name)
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
            hc = p.get("header_column")
            if hc is not None and not (isinstance(hc, str) and LOWER.fullmatch(hc) and hc in known[p["table"]][1]):
                bad("parent.header_column must be a column of the header table (the line's parent.column is joined to it)")
            if set(p) - {"table", "column", "header_column"}:
                bad("parent takes table, column and header_column only")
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
        if not isinstance(e.get("trim_trailing_spaces", True), bool):
            bad(f"trim_trailing_spaces must be true or false (a JSON boolean, not {e['trim_trailing_spaces']!r})")
        flt = e.get("filter")
        if flt is not None:
            ok = isinstance(flt, dict) and set(flt) in ({"column", "equals"}, {"column", "in"}) and isinstance(flt["column"], str)
            ok = ok and IDENT.fullmatch(flt["column"]) is not None
            vals = ([flt["equals"]] if "equals" in flt else flt["in"]) if ok else None
            ok = ok and isinstance(vals, list) and vals and len(set(map(str, vals))) == len(vals)
            ok = ok and all(isinstance(v, (str, int)) and not isinstance(v, bool) for v in vals)
            if not ok:
                bad('filter must be {"column": FIREBIRD_COLUMN, "equals": value} or {"column": FIREBIRD_COLUMN, "in": [values]}')
            back = {v: k for k, v in ren.items()}
            listed = {back.get(c, c.upper()) for c in cols} | set(drop)
            if flt["column"] not in listed:
                bad(f"filter column {flt['column']} is not a column of this table (an API column, a renamed one, or a Firebird-only one listed in drop)")
        mb = e.get("marker_blind_columns", [])
        if not isinstance(mb, list) or not all(isinstance(c, str) and c in cols for c in mb) or (mb and e["kind"] == "line"):
            bad("marker_blind_columns must be a list of columns of a header or master table (compare_full explains a change in them that moves no marker)")
        inputs = {ren.get(c, c.lower()) for c in drop}
        res = _resolve(e, set(cols), inputs, bad)
        read = {a for r in res.values() if r["kind"] == "derive" for a in r["derive"]["args"] if a in inputs}
        if e["kind"] == "line" and not any(k in cols for k in ("dtlkey", "autokey")) and any(r["kind"] in ("api", "carry") for r in res.values()):
            bad("api and carry columns of a line table need a line key (dtlkey or autokey) to match the stored lines by")
        out[name] = {**e, "filter": flt, "trim_trailing_spaces": e.get("trim_trailing_spaces", True), "renames": ren, "drop": drop, "verify": bool(e.get("verify")), "endpoint": endpoint,
                     "erp_columns": cols, "resolve": res, "hidden": frozenset(read),
                     "unwritten": frozenset(c for c, r in res.items() if r["kind"] in UNWRITTEN)}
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
    """What differs between erp_raw's columns and the Firebird table's, for one table.

    `missing` = erp_raw columns Firebird lacks AND that have no resolve rule: those block the full load.
    `resolved` = {column: kind} for the ones with a rule; `verify` = rules still to be checked with the DBA.
    """
    got = {erp_column(entry, c) for c in fb_columns if c not in entry["drop"]}
    want = {c for c in entry["erp_columns"] if not c.startswith("_")}
    res = entry["resolve"]
    problems = []
    need = [("marker", entry["marker"]), ("key", entry["key"] and fb_column(entry, entry["key"]))]
    need.append(("parent column", entry["kind"] == "line" and fb_column(entry, entry["parent"]["column"]) or None))
    for what, col in need:
        if col and erp_column(entry, col) not in got:
            problems.append(f"{what} column {col} not found in Firebird")
    return {"missing": sorted(want - got - set(res)), "extra": sorted(got - want - entry["unwritten"]), "problems": problems,
            "resolved": {c: res[c]["kind"] for c in sorted(res) if c not in got},  # may be an API extra the catalog lacks
            "overridden": sorted(set(res) & got),  # Firebird has it, the rule wins
            "verify": sorted(c for c, r in res.items() if r["verify"])}


def format_report(name, entry, r):
    head = f"{name}  <-  {entry['firebird_table']}  ({entry['kind']}, marker={entry['marker'] or '-'}"
    out = [head + (", VERIFY)" if entry["verify"] else ")")]
    if r["missing"]:
        out.append(f"    in erp_raw, not in Firebird, NO RULE (NULL on every row): {', '.join(r['missing'])}")
    if r["resolved"]:
        out.append("    resolved by rule: " + ", ".join(f"{c} ({k})" for c, k in r["resolved"].items()))
    if r["overridden"]:
        out.append(f"    in Firebird too, the rule wins: {', '.join(r['overridden'])}")
    if r["verify"]:
        out.append(f"    rules to verify with the DBA/ERP: {', '.join(r['verify'])}")
    if r["extra"]:
        out.append(f"    in Firebird, not in erp_raw (added as new columns): {', '.join(r['extra'])}")
    out += [f"    PROBLEM: {p}" for p in r["problems"]]
    if len(out) == 1:
        out[0] += "  -> identical columns"
    if r.get("blobs"):
        out.append(f"    BLOB columns (written as base64 of the raw bytes, as the API returns them): {', '.join(r['blobs'])}")
    return "\n".join(out)


def written(entry, columns):
    """The erp_raw columns of `columns` (catalog dicts) that a Firebird run writes: not dropped, api or carry."""
    return [c for c in columns if c["name"] not in entry["unwritten"]]


def derive(rule, row):
    """Value of a derive rule from the row's values: Decimal (concat: text), any NULL in -> NULL out (coalesce skips NULLs)."""
    vals = [decimal.Decimal(str(a)) if isinstance(a, (int, float)) else row.get(a) for a in rule["args"]]
    if rule["op"] == "coalesce":
        return next((v for v in vals if v is not None), None)
    if any(v is None for v in vals):
        return None
    if rule["op"] == "concat":  # numbers as plain digits (no exponent), text without CHAR padding
        return rule.get("sep", "").join(format(v, "f") if isinstance(v, decimal.Decimal) else
                                        format(decimal.Decimal(str(v)), "f") if isinstance(v, float) else str(v).rstrip(" ") for v in vals)
    with decimal.localcontext() as ctx:
        ctx.prec = 38
        acc = decimal.Decimal(str(vals[0]))
        for v in vals[1:]:
            v = decimal.Decimal(str(v))
            acc = acc + v if rule["op"] == "add" else acc - v if rule["op"] == "sub" else acc * v
        return None if rule.get("null_if_zero") and acc == 0 else acc  # the API sends NULL, not 0, for an empty line


NEEDS = {"derive": "run verify_rules.py: the rule must match the API file on every sampled row (then remove \"verify\")",
         "carry": "no Firebird source known: the stored value is kept and new keys stay NULL. Ask the DBA/ERP vendor, or accept",
         "api": "filled by the API top-up; check one document with api_sample.py",
         "const": "compare with the API file (compare_full.py) before removing \"verify\"",
         "lookup": "compare with the API file (compare_full.py) before removing \"verify\"",
         "drop": "confirm the column is not needed"}


def pending_rules(tmap):
    """Rules still marked verify, grouped: [(column, rule text, what it needs, [tables])]. They do not block a full load."""
    groups = {}
    for name, e in tmap.items():
        for col, r in e["resolve"].items():
            if r["verify"]:
                k = r["kind"]
                text = k + (" " + json.dumps(r[k], separators=(",", ":")) if k in ("derive", "lookup", "const") else "")
                groups.setdefault((col, text, NEEDS[k]), []).append(name)
    return [(c, t, n, sorted(v)) for (c, t, n), v in sorted(groups.items())]


def filter_todo(entry):
    """True when the table's row filter still has the placeholder TODO (the values are set by the user after fb_discover.py --distinct)."""
    f = entry.get("filter") or {}
    return "TODO" in (f["in"] if "in" in f else [f.get("equals")])


def gate(tmap, reports, tables, accept, allow_verify=False):
    """Reasons a full load must not start (empty list = go). `reports` = {table: report_one(...)}. `allow_verify`: a table marked
    verify no longer blocks (firebird_sync.command only passes it for a scratch folder)."""
    why = []
    for t in tables:
        e, r = tmap[t], reports[t]
        if filter_todo(e):
            why.append(f"{t}: the filter value is still TODO in the map. Set it (fb_discover.py --distinct), then load")
        if e["verify"] and not allow_verify:
            why.append(f"{t}: marked verify in the map. Check it with the DBA, then remove the flag")
        why += [f"{t}: {p}" for p in r["problems"]]
        if r["missing"] and t not in accept:
            why.append(f"{t}: {len(r['missing'])} erp_raw columns missing in Firebird with no resolve rule "
                       f"({', '.join(r['missing'][:6])}{'...' if len(r['missing']) > 6 else ''}). Add a rule, or --accept-missing {t}")
    return why
