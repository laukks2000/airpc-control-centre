"""Does a derive rule give the value the API file already holds? Offline, read only, run by a person.

For every derive rule in firebird_map.json (and the journalentry candidates, which have no rule yet) it takes a sample of
the stored erp_raw file, computes each candidate formula with the SAME code the sync uses (fb_map.derive + ec.convert) and
counts, per candidate: compared, matched, mismatched, null_mismatch (one side NULL), rounding_only (equal at 2 decimals).
The map's own rule is always one of the candidates. A candidate that matches every row prints the JSON to paste into the map.

  uv run --with pyarrow --with azure-identity --with azure-storage-file-datalake python verify_rules.py --config site.json
  uv run --with pyarrow python verify_rules.py --local <folder holding erp_raw/>        (no Azure)
  ... --path erp_raw --sample 20000 --tables customer_sdsbranch --csv verify_rules.csv

Inputs a rule reads that the stored file does not have (geolat, geolong: Firebird only) come from --inputs <folder>, a
trial output written with `full --keep-dropped` (see README). Writes verify_rules.csv; never writes to Azure; row data
shown: the first 5 mismatching keys per candidate (and 3 stored examples of a text column).
"""

import argparse
import csv
import decimal
import json
import sys

import erp_core as ec
import fb_map
import readonly_io

NOT_SIGNED = ("_row_hash", "_synced_at", "_run_id")


def _op(op, *args, sep=None, nz=False):
    return {"op": op, "args": list(args), **({} if sep is None else {"sep": sep}), **({"null_if_zero": True} if nz else {})}


def _with_tax(base, other):  # a "with tax" amount: the base plus a tax column, or the base alone, or the other side
    return [(f"{base}+localtaxamt", _op("add", base, "localtaxamt")),
            (f"{base}+exempted_localtaxamt", _op("add", base, "exempted_localtaxamt")),
            (f"{base}+localtaxamt+exempted_localtaxamt", _op("add", base, "localtaxamt", "exempted_localtaxamt")),
            (f"{base}-localtaxamt", _op("sub", base, "localtaxamt")),
            (base, _op("coalesce", base)), (other, _op("coalesce", other))]


CANDIDATES = {
    "amountwithtax": [("amount+taxamt", _op("add", "amount", "taxamt")),
                      ("amount+taxamt, 0 -> NULL", _op("add", "amount", "taxamt", nz=True)), ("amount", _op("coalesce", "amount")),
                      ("localamount+localtaxamt", _op("add", "localamount", "localtaxamt"))],
    "geocoordinate": [(f'"lat{s}long"', _op("concat", "geolat", "geolong", sep=s)) for s in (",", ", ", " ")],
    "localcrwithtax": _with_tax("localcr", "localdr"),
    "localdrwithtax": _with_tax("localdr", "localcr"),
}
NO_RULE_YET = {"journalentry_sdsdocdetail": ["localcrwithtax", "localdrwithtax"]}  # candidates only: add a rule if one matches


def wanted(tmap, only):
    """[(table, column, map rule or None)]: every derive rule of the map, plus the tables with candidates only."""
    out = [(t, c, r["derive"]) for t, e in tmap.items() for c, r in e["resolve"].items() if r["kind"] == "derive"]
    out += [(t, c, None) for t, cols in NO_RULE_YET.items() for c in cols if t in tmap and c not in tmap[t]["resolve"]]
    return [x for x in out if not only or x[0] in only]


def sample(table, n):
    """At most n rows, evenly spread over the file (not just the oldest)."""
    if table.num_rows <= n:
        return table
    step = table.num_rows / n
    return table.take([int(i * step) for i in range(n)])


def inputs_for(storage, folder, table, key, rows, missing):
    """The columns `missing` from the stored file, read from the --inputs folder and matched by key."""
    t = readonly_io.read_table(storage, folder, table, [key, *missing]) if folder else None
    if t is None or not set(missing) <= set(t.column_names):
        return False
    have = {r[key]: r for r in t.to_pylist()}
    for r in rows:
        r.update({c: have.get(r[key], {}).get(c) for c in missing})
    return True


def score(rule, rows, column, typ, key):
    """Count how the rule's value (typed as the writer types it) compares with the stored `column` over `rows`."""
    out = {"compared": 0, "matched": 0, "mismatched": 0, "null_mismatch": 0, "rounding_only": 0, "examples": []}
    for r in rows:
        try:
            got = ec.convert(fb_map.derive(rule, r), typ)
        except (ValueError, decimal.InvalidOperation, TypeError, OverflowError):
            got = None
        want = r[column]
        out["compared"] += 1
        if got == want:
            out["matched"] += 1
        elif got is None or want is None:
            out["null_mismatch"] += 1
        elif isinstance(got, decimal.Decimal) and isinstance(want, decimal.Decimal) and round(got, 2) == round(want, 2):
            out["rounding_only"] += 1
        else:
            out["mismatched"] += 1
        if got != want and len(out["examples"]) < 5:
            out["examples"].append((r[key], want, got))
    return out


def run(a, storage, say=print):
    """Returns the CSV rows. `a` = parsed arguments."""
    catalog = ec.load_catalog()
    tmap = fb_map.load_map(a.map, catalog)
    types = {s["table"]: {c["name"]: c["type"] for c in s["columns"]} for s in catalog.values() if s["kind"] != "report"}
    types.update({c["table"]: {x["name"]: x["type"] for x in c["columns"]} for s in catalog.values() if s["kind"] != "report"
                  for c in s["children"].values()})
    only = {x.strip() for x in a.tables.split(",") if x.strip()}
    say(f"command: {readonly_io.command_line()}")
    say(f"stored files: {a.path}/<table>.parquet, sample {a.sample:,} rows per table\n")
    rows_out = []
    for table, column, mine in wanted(tmap, only):
        e = tmap[table]
        key = e["key"] or next((k for k in ("dtlkey", "autokey") if k in e["erp_columns"]), None)
        stored = readonly_io.read_table(storage, a.path, table)
        if stored is None or column not in stored.column_names or key not in stored.column_names:
            say(f"{table}.{column}: no stored file with that column (and key {key}): skipped\n")
            continue
        typ = types[table][column]
        rows = sample(stored, a.sample).to_pylist()
        cands = ([("map rule", mine)] if mine else []) + [c for c in CANDIDATES.get(column, []) if c[1] != mine]
        say(f"{table}.{column}  ({len(rows):,} of {stored.num_rows:,} rows)")
        if typ == "STRING":
            say("    stored examples: " + " | ".join(repr(r[column]) for r in [x for x in rows if x[column] is not None][:3]))
        loaded = {}
        for label, rule in cands:
            need = sorted({x for x in rule["args"] if isinstance(x, str)} - set(stored.column_names))
            if need and not loaded.get(tuple(need)):
                loaded[tuple(need)] = inputs_for(storage, a.inputs, table, key, rows, need)
            if need and not loaded[tuple(need)]:
                say(f"  {label:42} skipped: needs {need}, not in the stored file and no --inputs with them")
                continue
            s = score(rule, rows, column, typ, key)
            rows_out.append({"table": table, "column": column, "candidate": label, **{k: s[k] for k in
                             ("compared", "matched", "mismatched", "null_mismatch", "rounding_only")}})
            say(f"  {label:42} matched {s['matched']:,}/{s['compared']:,}  mismatched {s['mismatched']:,}  "
                f"null {s['null_mismatch']:,}  rounding only {s['rounding_only']:,}")
            for k, want, got in s["examples"]:
                say(f"        {key}={k}: stored {want!r}, rule {got!r}")
            if s["matched"] == s["compared"] and s["compared"]:
                say(f'      -> 100%: use  "{column}": {{"derive": {json.dumps(rule)}, "verify": true}}  then remove "verify"')
        say("")
    with open(a.csv, "w", newline="") as f:
        w = csv.DictWriter(f, ["table", "column", "candidate", "compared", "matched", "mismatched", "null_mismatch", "rounding_only"])
        w.writeheader()
        w.writerows(rows_out)
    full = [(r["table"], r["column"]) for r in rows_out if r["matched"] == r["compared"] and r["compared"]]
    say(f"wrote {a.csv}: {len(rows_out)} candidates. 100% match: {sorted(set(full)) or 'none'}")
    return rows_out


def main(argv=None):
    p = argparse.ArgumentParser(description="Check derive rules against the stored erp_raw files. Read only.", allow_abbrev=False)
    readonly_io.add_args(p)
    p.add_argument("--path", default="erp_raw", help="folder of the API-written files in the container (default erp_raw)")
    p.add_argument("--inputs", metavar="FOLDER", help="folder of a trial output written with `full --keep-dropped` (geolat, geolong...)")
    p.add_argument("--tables", default="", help="comma list of erp_raw tables (default: all with a derive rule)")
    p.add_argument("--sample", type=int, default=20000, help="rows per table (default 20000)")
    p.add_argument("--csv", default="verify_rules.csv")
    a = p.parse_args(argv)
    run(a, readonly_io.open_storage(a))
    return 0


if __name__ == "__main__":
    sys.exit(main())
