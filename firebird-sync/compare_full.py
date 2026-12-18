"""Is a trial output 1:1 with the API file? Offline, read only, run by a person.

Compares erp_raw/<table>.parquet (written by the API sync) with the same file in a trial folder (written by
`full --tables salesorder` with erpRawPath = erp_raw_trial). Per table: row counts, keys on one side only, columns on one
side only, column order, type differences, and per column how many rows differ. Joined on the table key (dockey, dtlkey).
The columns that have a carry, api or drop rule in the map are not compared: they are listed with how many are NULL on the
trial side. PASS only if columns, order, types, keys and every other value match.

  --api-null-ok COL,COL   for these columns a row whose API value is NULL is not compared (reported as "API NULL (legacy
                          import)"); a row where the API has a value must match exactly
Per differing column it also counts how many of those rows have a changed updatecount (edited since the API pull: not a bug).

  uv run --with pyarrow --with azure-identity --with azure-storage-file-datalake python compare_full.py --config site.json \\
      --api erp_raw --trial erp_raw_trial --tables salesorder,salesorder_sdsdocdetail
  uv run --with pyarrow python compare_full.py --local <folder holding both> ...             (no Azure)

Writes compare_<table>.csv. Never writes to Azure. Shown on the console: the first 3 differing keys per column.
"""

import argparse
import csv
import sys

import erp_core as ec
import fb_map
import pyarrow as pa
import pyarrow.compute as pc
import readonly_io

NOT_COMPARED = ("_row_hash", "_synced_at", "_run_id")  # differ by construction (hash recipe, time): a type difference here is a note
SKIPPED = ("carry", "api", "drop")  # rules whose column a Firebird run does not write


def differing(x, y):
    """Boolean array: the two columns differ (a NULL against a value counts, two NULLs do not)."""
    if x.type != y.type:
        y = y.cast(x.type)
    one_null = pc.xor(pc.is_null(x), pc.is_null(y))
    return pc.or_(pc.fill_null(pc.not_equal(x, y), False), one_null)


def compare(name, entry, api, trial, say, null_ok=()):
    """Returns (csv rows, reasons it is not a PASS)."""
    key = entry["key"]
    rules = {c: r["kind"] for c, r in entry["resolve"].items() if r["kind"] in SKIPPED}
    rows, why = [], []
    a_cols, t_cols = api.column_names, trial.column_names
    only_a = [c for c in a_cols if c not in t_cols]
    only_t = [c for c in t_cols if c not in a_cols]
    say(f"{name}: API {api.num_rows:,} rows, trial {trial.num_rows:,} rows")
    unexpected_a, unexpected_t = [c for c in only_a if c not in rules], [c for c in only_t if c not in rules]
    for c in only_a:
        rows.append({"column": c, "kind": "only_api" + (f" (rule: {rules[c]})" if c in rules else "")})
    for c in only_t:
        rows.append({"column": c, "kind": "only_trial"})
    if unexpected_a:
        why.append(f"columns only in the API file: {unexpected_a}")
    if unexpected_t:
        why.append(f"columns only in the trial: {unexpected_t}")
    sa, st = [c for c in a_cols if c not in rules], [c for c in t_cols if c not in rules]  # the order that must match
    if [c for c in sa if c in st] != [c for c in st if c in sa]:
        why.append(f"column order differs: API {sa[:12]}... trial {st[:12]}...")
    common = [c for c in a_cols if c in t_cols]
    for c in common:
        ta, tt = str(api.schema.field(c).type), str(trial.schema.field(c).type)
        if ta != tt and c in NOT_COMPARED:  # e.g. _synced_at timestamp[ns] vs timestamp[us, tz=UTC]: written differently, not a defect
            rows.append({"column": c, "kind": "note", "api_type": ta, "trial_type": tt, "note": "type differs, not compared"})
            say(f"   note: {c} is {ta} in the API file and {tt} in the trial (not compared)")
        elif ta != tt and c not in rules:
            why.append(f"type of {c}: API {ta}, trial {tt}")
            rows.append({"column": c, "kind": "type", "api_type": ta, "trial_type": tt})
    if key not in common:
        return rows, why + [f"key {key} is not in both files"]
    dup = [n for n, t in (("API", api), ("trial", trial)) if t.num_rows != len(pc.unique(t[key]))]
    if dup:
        return rows, why + [f"duplicate keys in: {dup}: values not compared"]
    only_api_keys = api.filter(pc.invert(pc.is_in(api[key], value_set=trial[key].cast(api.schema.field(key).type)))).num_rows
    only_trial_keys = trial.filter(pc.invert(pc.is_in(trial[key], value_set=api[key].cast(trial.schema.field(key).type)))).num_rows
    rows.append({"column": "(keys)", "kind": "summary", "rows_differ": only_api_keys + only_trial_keys,
                 "note": f"{only_api_keys:,} keys only in the API file, {only_trial_keys:,} only in the trial"})
    if only_api_keys or only_trial_keys:
        why.append(f"keys only in one side: {only_api_keys:,} API, {only_trial_keys:,} trial")
    cols = [c for c in common if c != key and c not in rules and c not in NOT_COMPARED]
    joined = api.select([key, *cols]).join(
        trial.select([key, *cols]).rename_columns([key, *(f"t__{c}" for c in cols)]), keys=key, join_type="inner")
    say(f"   joined on {key}: {joined.num_rows:,} rows in both")
    edited = differing(joined["updatecount"], joined["t__updatecount"]) if "updatecount" in cols else None
    for c in cols:
        try:
            bad = differing(joined[c], joined[f"t__{c}"])
            legacy = 0
            if c in null_ok:  # the API never had a value here: nothing to compare
                api_null = pc.is_null(joined[c])
                legacy = pc.sum(api_null.cast(pa.int64())).as_py() or 0
                bad = pc.and_(bad, pc.invert(api_null))
                rows.append({"column": c, "kind": "api_null", "api_null": legacy, "note": "API NULL (legacy import), not compared"})
                say(f"   {c}: API NULL (legacy import), {legacy:,} rows")
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
            rows.append({"column": c, "kind": "compared", "rows_differ": joined.num_rows, "note": "types cannot be compared"})
            why.append(f"{c}: types cannot be compared")
            continue
        n = pc.sum(bad.cast(pa.int64())).as_py() or 0
        moved = None if edited is None or c == "updatecount" else pc.sum(pc.and_(bad, edited).cast(pa.int64())).as_py() or 0
        rows.append({"column": c, "kind": "compared", "rows_differ": n, "updatecount_changed": "" if moved is None else moved})
        if n:
            why.append(f"{c}: {n:,} rows differ")
            ex = joined.filter(bad).slice(0, 3).select([key, c, f"t__{c}"]).to_pylist()
            said = "" if moved is None else f" ({moved:,} of them with a changed updatecount: edited since the API pull)"
            say(f"   {c}: {n:,} differ{said}, e.g. " + "; ".join(f"{key}={r[key]} API {r[c]!r} trial {r[f't__{c}']!r}" for r in ex))
    for c, kind in sorted(rules.items()):
        nulls = trial[c].null_count if c in t_cols else trial.num_rows
        rows.append({"column": c, "kind": f"rule: {kind}", "trial_null": nulls, "note": "column absent in the trial" if c not in t_cols else ""})
        say(f"   {c}: rule {kind}, not compared; {nulls:,} of {trial.num_rows:,} NULL in the trial")
    return rows, why


def run(a, storage, say=print):
    """Returns {table: [reasons it is not a PASS]}."""
    catalog = ec.load_catalog()
    tmap = fb_map.load_map(a.map, catalog)
    say(f"command: {readonly_io.command_line()}\n")
    out = {}
    null_ok = {x.strip() for x in (getattr(a, "api_null_ok", "") or "").split(",") if x.strip()}
    for name in [x.strip() for x in a.tables.split(",") if x.strip()]:
        if name not in tmap or not tmap[name]["key"]:
            out[name] = ["not a mapped table with a key"]
            say(f"{name}: not a mapped table with a key: skipped")
            continue
        api, trial = readonly_io.read_table(storage, a.api, name), readonly_io.read_table(storage, a.trial, name)
        if api is None or trial is None:
            out[name] = [f"no file {a.api if api is None else a.trial}/{name}.parquet"]
            say(f"{name}: {out[name][0]}")
            continue
        rows, why = compare(name, tmap[name], api, trial, say, null_ok)
        path = f"compare_{name}.csv"
        with open(path, "w", newline="") as f:
            w = csv.DictWriter(f, ["column", "kind", "api_type", "trial_type", "rows_differ", "updatecount_changed", "api_null", "trial_null", "note"])
            w.writeheader()
            w.writerows(rows)
        out[name] = why
        say(f"   wrote {path}\n   {name}: {'PASS' if not why else 'FAIL'}" + "".join(f"\n      - {w}" for w in why) + "\n")
    say("PASS" if not any(out.values()) else "FAIL: " + ", ".join(t for t, w in out.items() if w))
    return out


def main(argv=None):
    p = argparse.ArgumentParser(description="Compare the API file with a trial output. Read only.", allow_abbrev=False)
    readonly_io.add_args(p)
    p.add_argument("--api", default="erp_raw", help="folder of the API-written files (default erp_raw)")
    p.add_argument("--trial", required=True, help="folder of the trial output, e.g. erp_raw_trial")
    p.add_argument("--tables", default="salesorder,salesorder_sdsdocdetail")
    p.add_argument("--api-null-ok", default="", metavar="COLUMN[,COLUMN]",
                   help="columns whose NULLs on the API side are legacy: those rows are counted, not compared")
    a = p.parse_args(argv)
    return 0 if not any(run(a, readonly_io.open_storage(a)).values()) else 1


if __name__ == "__main__":
    sys.exit(main())
