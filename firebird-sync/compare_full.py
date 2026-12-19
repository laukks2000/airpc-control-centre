"""Is a trial output 1:1 with the API file? Offline, read only, run by a person.

Compares erp_raw/<table>.parquet (written by the API sync) with the same file in a trial folder (written by
`full --tables salesorder` with erpRawPath = erp_raw_trial). Joined on the table key (dockey, dtlkey). Per table: row counts,
columns on one side only, column order, types, and every difference, which is sorted into one of:
  edited                     the header's updatecount differs (lines: their header's does): changed in the ERP since the API pull.
                             A table with marker LASTMODIFIED and no updatecount column (customer, pricetag, stockgroup, tax) uses
                             lastmodified instead, compared as stored (the sync has already put it in UTC / the API's form)
  new                        only in the trial (lines: their header is only in the trial)
  deleted in source          only in the API file (lines: their header is only in the API file)
  printed since the API pull printcount is higher in the trial
  marker-blind change        a header row whose updatecount AND lastmodified are unchanged, in a column listed under
                             "marker_blind_columns" of that table in firebird_map.json (the ERP changes it without touching
                             either marker, e.g. a payment or an e-invoice status). Counted per column. Other columns: UNEXPLAINED
  API side decoded           the trial holds base64 and its decoded bytes (utf-8, then cp1252) equal the API text (legacy import)
  API NULL (legacy import)   --api-null-ok COL,COL: the API value is NULL for these columns, not compared
  UNEXPLAINED                anything else. PASS only when this is 0 (and columns, order and types match); exit code 0 / 1.
A table with no marker (map "marker": null; a line follows its header's) cannot prove an edit. It keeps new / deleted (key presence);
every differing column on joined keys is an "unverifiable edit (no marker)", never UNEXPLAINED: per column the count, the percent of
joined rows and up to 5 samples (key, API, trial; 80 characters). A column over 5% is SYSTEMATIC, likely a rule defect. Verdict: PASS
only with no SYSTEMATIC column and unverifiable rows under 1% of the joined rows, else REVIEW (exit code 2) with the reason.
The columns that have a carry, api or drop rule in the map are not compared: they are listed with how many are NULL in the trial.
For a column only the API file has: its NULL count and the 5 most frequent values, to choose a rule from.
For a derive rule (add, sub, mul) of a column in --api-null-ok: the lines whose result is 0 in documents the API filled, split
by API value (NULL / 0) and trial value, with a suggestion for null_if_zero.

  uv run --with pyarrow --with azure-identity --with azure-storage-file-datalake python compare_full.py --config site.json \\
      --api erp_raw --trial erp_raw_trial --tables salesorder,salesorder_sdsdocdetail
  uv run --with pyarrow python compare_full.py --local <folder holding both> ...             (no Azure)

Writes compare_<table>.csv. Never writes to Azure. Row values are shown for the first 3 keys of a finding only.
"""

import argparse
import base64
import csv
import sys
from collections import Counter

import erp_core as ec
import fb_map
import pyarrow as pa
import pyarrow.compute as pc
import readonly_io

NOT_COMPARED = ("_row_hash", "_synced_at", "_run_id")  # differ by construction (hash recipe, time): a type difference here is a note
SKIPPED = ("carry", "api", "drop")  # rules whose column a Firebird run does not write
SYSTEMATIC_PCT, UNVERIFIABLE_PCT, SAMPLES = 5, 1, 5  # no-marker tables: a column over 5% of joined rows; rows under 1% still PASS
ZERO_OPS = ("add", "sub", "mul")  # derive ops that can end in 0 (null_if_zero is allowed on these only)


def differing(x, y):
    """Boolean array: the two columns differ (a NULL against a value counts, two NULLs do not)."""
    if x.type != y.type:
        y = y.cast(x.type)
    one_null = pc.xor(pc.is_null(x), pc.is_null(y))
    return pc.or_(pc.fill_null(pc.not_equal(x, y), False), one_null)


def count(mask):
    return pc.sum(mask.cast(pa.int64())).as_py() or 0


def member(x, keys):
    """Boolean array: x is one of `keys` (None = nobody)."""
    return pa.array([False] * len(x), pa.bool_()) if keys is None else pc.is_in(x, value_set=keys.cast(x.type))


def edit_column(entry, a_cols, t_cols):
    """The column that proves an edit: updatecount, else lastmodified for a LASTMODIFIED-marker table without updatecount, else None."""
    both = lambda c: c in a_cols and c in t_cols
    return "updatecount" if both("updatecount") else "lastmodified" if entry.get("marker") == "LASTMODIFIED" and both("lastmodified") else None


def classify(entry, api, trial):
    """The documents of a header or master table by what happened: {edited, new, deleted} -> Arrow arrays of keys."""
    key = entry["key"]
    new = trial.filter(pc.invert(member(trial[key], api[key])))[key]
    deleted = api.filter(pc.invert(member(api[key], trial[key])))[key]
    edited = pa.array([], api.schema.field(key).type)
    proof = edit_column(entry, api.column_names, trial.column_names)
    if proof:
        j = api.select([key, proof]).join(trial.select([key, proof]).rename_columns([key, "t__uc"]), keys=key, join_type="inner")
        edited = j.filter(differing(j[proof], j["t__uc"]))[key]
    return {"edited": edited, "new": new, "deleted": deleted}


def decodes_to(text, plain):
    """The trial's base64 `text` is the API's `plain` text once decoded (utf-8, then cp1252)."""
    try:
        raw = base64.b64decode(text, validate=True)
    except ValueError:
        return False
    for enc in ("utf-8", "cp1252"):
        try:
            if raw.decode(enc) == plain:
                return True
        except UnicodeDecodeError:
            pass
    return False


def decoded_mask(x, y, bad):
    """Of the differing rows, those where the trial (y) is the base64 of the API text (x). None if there are none."""
    if not (pa.types.is_string(x.type) or pa.types.is_large_string(x.type)) or not count(bad):
        return None
    idx = pc.indices_nonzero(bad).to_pylist()
    ok = {i for i, a, t in zip(idx, x.take(idx).to_pylist(), y.take(idx).to_pylist()) if a is not None and t is not None and decodes_to(t, a)}
    return pa.array([i in ok for i in range(len(bad))], pa.bool_()) if ok else None


def top_values(col, n=5):
    try:
        vc = [(d["values"], d["counts"]) for d in pc.value_counts(col).to_pylist() if d["values"] is not None]
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
        return None
    return sorted(vc, key=lambda x: -x[1])[:n]


def state(v):
    return "NULL" if v is None else "0" if v == 0 else "value"


def zero_report(entry, joined, c, say, rows):
    """null_if_zero for derive column c: among documents with at least one API value, how the lines whose result is 0 look."""
    rule, ref = entry["resolve"][c]["derive"], entry["parent"]["column"] if entry["kind"] == "line" else entry["key"]
    if ref not in joined.column_names:
        return
    pulled = pc.unique(joined.filter(pc.invert(pc.is_null(joined[c])))[ref])
    sub = joined.filter(member(joined[ref], pulled))
    args = [a for a in rule["args"] if isinstance(a, str)]
    plain, seen = {**rule, "null_if_zero": False}, Counter()
    for r in sub.select([*args, c, f"t__{c}"]).to_pylist():
        if fb_map.derive(plain, r) == 0:
            seen[(state(r[c]), state(r[f"t__{c}"]))] += 1
    api_null, api_zero = sum(v for (a, _), v in seen.items() if a == "NULL"), sum(v for (a, _), v in seen.items() if a == "0")
    detail = "; ".join(f"API {a} / trial {t}: {v:,}" for (a, t), v in sorted(seen.items())) or "none"
    say(f"   {c}: lines with result 0 in {len(pulled):,} documents the API filled: {detail}")
    if api_null + api_zero == 0:
        verdict = "no line with result 0 in an API-filled document: no suggestion"
    else:
        verdict = f"suggested null_if_zero: {'true' if api_null >= api_zero else 'false'}" + (
            f" (mixed: API NULL {api_null:,}, API 0 {api_zero:,}: decide by hand)" if api_null and api_zero else "")
    say(f"   {c}: {verdict} (map now: {rule.get('null_if_zero', False)})")
    rows.append({"column": c, "kind": "null_if_zero", "note": f"{verdict}; {detail}"})


def cut(v, n=80):
    return repr(v) if len(str(v)) <= n else repr(str(v)[:n]) + "..."


def top3(col):
    return "; ".join(f"{v} x{k:,}" for v, k in top_values(col, 3) or []) or "none"


def is_text(t):
    return pa.types.is_string(t) or pa.types.is_large_string(t)


def trailing_space_evidence(api, key, c, joined, say):
    """Evidence only (changes no verdict): rows of text column c where the API value minus trailing SPACES (not tab / newline) is the trial value."""
    x, y = joined[c], joined[f"t__{c}"]
    if not (is_text(x.type) and is_text(y.type)):
        return
    y = y.cast(x.type)
    hit = pc.and_(differing(x, y), pc.fill_null(pc.equal(pc.utf8_rtrim(x, " "), y), False))
    n = count(hit)
    if not n:
        return
    rows = joined.filter(hit)
    say(f"   {c}: evidence: trailing-space class: {n:,} rows where the API value without trailing spaces equals the trial value")
    if "_synced_at" in api.column_names:
        sync = api["_synced_at"]
        say(f"      API _synced_at among these rows, top 3: {top3(api.filter(member(api[key], rows[key]))['_synced_at'])}")
        say(f"      API _synced_at over the whole API file, top 3: {top3(sync)}")
        ints = sync.cast(pa.int64())  # pc.mode has no timestamp kernel
        mode = pc.mode(ints)
        if len(mode):
            common = mode[0]["mode"]
            other = pc.fill_null(pc.not_equal(ints, common), True)  # a NULL _synced_at is not the most common one
            ends = pc.fill_null(pc.ends_with(api[c], " "), False)
            say(f"      API rows with a _synced_at other than the most common ({pa.array([common.as_py()], pa.int64()).cast(sync.type)[0]}) "
                f"and a {c} ending with a space: {count(pc.and_(other, ends)):,}")
    else:
        say("      no _synced_at in the API file")
    say("      samples (key, last 5 characters of the API value, trial value): " + "; ".join(
        f"{key}={r[key]} {r[c][-5:]!r} {cut(r[f't__{c}'])}" for r in rows.slice(0, 3).select([key, c, f"t__{c}"]).to_pylist()))


def api_null_evidence(api, key, c, joined, say):
    """Evidence only (changes no verdict) for a column covered by --api-null-ok."""
    x, y = joined[c], joined[f"t__{c}"]
    a_null, t_null = pc.is_null(x), pc.is_null(y)
    both = pc.and_(pc.invert(a_null), pc.invert(t_null))
    diff = pc.and_(both, differing(x, y))
    n_both, n_diff = count(both), count(diff)
    say(f"   {c}: evidence: --api-null-ok: API NULL and trial not NULL: {count(pc.and_(a_null, pc.invert(t_null))):,}; both non-NULL: {n_both:,}, "
        f"equal {n_both - n_diff:,}, differ {n_diff:,}")
    if "_synced_at" in api.column_names:
        say(f"      API _synced_at among the API-NULL rows, top 3: {top3(api.filter(member(api[key], joined.filter(a_null)[key]))['_synced_at'])}")
    first = joined.filter(diff).slice(0, SAMPLES)
    rest = joined.filter(pc.and_(both, pc.invert(diff))).slice(0, SAMPLES - first.num_rows)
    if first.num_rows + rest.num_rows:
        say("      samples (differing first): " + "; ".join(f"{key}={r[key]} API {cut(r[c])} trial {cut(r[f't__{c}'])}" for r in (
            *first.select([key, c, f"t__{c}"]).to_pylist(), *rest.select([key, c, f"t__{c}"]).to_pylist())))
    if "_synced_at" in api.column_names:
        mode = top_values(api["_synced_at"], 1)  # the table's most common API _synced_at
        if mode:
            off = pc.fill_null(pc.not_equal(api["_synced_at"], pa.scalar(mode[0][0], api["_synced_at"].type)), True)
            odd = joined.filter(pc.and_(a_null, member(joined[key], api.filter(off)[key])))
            vals = odd[f"t__{c}"]
            say(f"      API-NULL rows whose _synced_at is not the table's most common ({mode[0][0]}): {odd.num_rows:,}; "
                f"trial NULL {vals.null_count:,}, trial not NULL {odd.num_rows - vals.null_count:,}"
                + ("; samples: " + "; ".join(f"{key}={r[key]} trial {cut(r[f't__{c}'])}" for r in odd.filter(pc.invert(pc.is_null(vals)))
                                              .select([key, f"t__{c}"]).slice(0, SAMPLES).to_pylist()) if odd.num_rows > vals.null_count else ""))


def multiset_rows(t, cols):
    """The table's rows as tuples of the columns `cols` (a value that cannot be hashed is shown as its repr)."""
    vals = [t[c].to_pylist() for c in cols]
    return [tuple(v if v.__hash__ is not None else repr(v) for v in r) for r in zip(*vals, strict=True)]


def compare_multiset(name, entry, api, trial, say, null_ok=()):
    """A table with no key (key: null): the rows of both sides as multisets. _synced_at, _row_hash and the columns of a carry/api/drop
    rule are left out. --api-null-ok: an API row with NULL in those columns is matched to a trial row equal in all the others. PASS: identical;
    REVIEW: differ by under 1% of the rows (the larger of the two one-sided counts, of the larger row count); FAIL: more."""
    rules = {c for c, r in entry["resolve"].items() if r["kind"] in SKIPPED}
    why = []
    say(f"{name}: API {api.num_rows:,} rows, trial {trial.num_rows:,} rows (no key: rows compared as multisets)")
    left = [c for c in api.column_names if c not in trial.column_names and c not in rules and c not in NOT_COMPARED]
    right = [c for c in trial.column_names if c not in api.column_names and c not in rules and c not in NOT_COMPARED]
    if left or right:
        why.append(f"columns only in the API file: {left}; only in the trial: {right}")
    cols = [c for c in api.column_names if c in trial.column_names and c not in rules and c not in NOT_COMPARED]
    for c in list(cols):
        if api.schema.field(c).type != trial.schema.field(c).type:
            try:
                trial = trial.set_column(trial.column_names.index(c), c, trial[c].cast(api.schema.field(c).type))
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
                why.append(f"type of {c}: API {api.schema.field(c).type}, trial {trial.schema.field(c).type}")
                cols.remove(c)
    say(f"   {len(cols)} columns compared; left out: {sorted(rules | {c for c in api.column_names + trial.column_names if c in NOT_COMPARED})}")
    only_a = Counter(multiset_rows(api, cols)) - Counter(multiset_rows(trial, cols))
    only_t = Counter(multiset_rows(trial, cols)) - Counter(multiset_rows(api, cols))
    legacy, ok = 0, [i for i, c in enumerate(cols) if c in null_ok]
    if ok and only_a and only_t:
        patterns = {}
        for r in only_a:
            if p := tuple(i for i in ok if r[i] is None):
                patterns.setdefault(p, []).append(r)
        for p, rows in sorted(patterns.items(), key=lambda x: len(x[0])):
            keep = [i for i in range(len(cols)) if i not in p]
            proj = {}
            for r in only_t:
                proj.setdefault(tuple(r[i] for i in keep), []).append(r)
            for r in rows:
                for m in proj.get(tuple(r[i] for i in keep), []):
                    n = min(only_a[r], only_t[m])
                    only_a[r] -= n
                    only_t[m] -= n
                    legacy += n
        only_a, only_t = +only_a, +only_t
    na, nt = sum(only_a.values()), sum(only_t.values())
    if legacy:
        say(f"   API NULL (legacy import), {', '.join(sorted(null_ok & set(cols)))}: {legacy:,} API rows matched to a trial row equal in every other column")
    say(f"   rows only in the API: {na:,}; only in the trial: {nt:,}")
    for label, extra in (("API", only_a), ("trial", only_t)):
        if extra:
            say(f"      only in the {label}, up to {SAMPLES} of {len(extra):,} distinct rows: " + " | ".join(
                ", ".join(f"{c}={cut(v)}" for c, v in zip(cols, r, strict=True)) + (f" (x{n:,})" if n > 1 else "") for r, n in list(extra.items())[:SAMPLES]))
    total = max(api.num_rows, trial.num_rows)
    differ = max(na, nt)
    pct = 100 * differ / total if total else 0
    if differ and pct < UNVERIFIABLE_PCT:
        why.append(f"REVIEW: {differ:,} of {total:,} rows differ ({pct:.2f}% < {UNVERIFIABLE_PCT}%): only in the API {na:,}, only in the trial {nt:,}")
    elif differ:
        why.append(f"{differ:,} of {total:,} rows differ ({pct:.2f}%): only in the API {na:,}, only in the trial {nt:,}, UNEXPLAINED")
    return [{"column": "(rows)", "kind": "multiset", "rows_differ": differ, "unexplained": 0 if not differ or pct < UNVERIFIABLE_PCT else differ,
             "note": f"only in API {na}, only in trial {nt}, API NULL matched {legacy}"}], why


def compare(name, entry, api, trial, say, null_ok=(), parent=None, no_marker=None):
    """Returns (csv rows, reasons it is not a PASS; a reason starting "REVIEW" is not a FAIL). `parent` = classify() of a line table's
    header (None: not known). `no_marker`: edits cannot be proven (default: the entry has marker null and is not a line; run() says it for lines)."""
    key = entry["key"]
    no_marker = (entry["kind"] != "line" and entry.get("marker") is None) if no_marker is None else no_marker
    rules = {c: r["kind"] for c, r in entry["resolve"].items() if r["kind"] in SKIPPED}
    rows, why = [], []
    a_cols, t_cols = api.column_names, trial.column_names
    only_a = [c for c in a_cols if c not in t_cols]
    only_t = [c for c in t_cols if c not in a_cols]
    say(f"{name}: API {api.num_rows:,} rows, trial {trial.num_rows:,} rows")
    unexpected_a, unexpected_t = [c for c in only_a if c not in rules], [c for c in only_t if c not in rules]
    for c in only_a:
        top, nulls = top_values(api[c]), api[c].null_count
        shown = "none" if not top else "; ".join(f"{str(v)[:40]!r} x{n:,}" for v, n in top)
        rows.append({"column": c, "kind": "only_api" + (f" (rule: {rules[c]})" if c in rules else ""), "api_null": nulls, "note": f"top values: {shown}"})
        say(f"   {c}: only in the API file{f' (rule: {rules[c]})' if c in rules else ''}; NULL {nulls:,} of {api.num_rows:,}; top values: {shown}")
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
    # what happened to the documents: a header by its own key, a line by its header (dockey)
    line = entry["kind"] == "line"
    ref = entry["parent"]["column"] if line else key
    groups = parent if line else classify(entry, api, trial)
    known = groups is not None and (line or edit_column(entry, a_cols, t_cols) is not None)
    if line and groups is None:
        say("   note: the header table could not be read, so no difference of the lines can be explained")
    gone = api.filter(pc.invert(member(api[key], trial[key])))
    added = trial.filter(pc.invert(member(trial[key], api[key])))
    g = {k: (None if groups is None else groups[k]) for k in ("edited", "new", "deleted")}
    if no_marker:
        g["edited"] = None  # nothing proves an edit here
    gone_deleted, gone_edited = member(gone[ref], g["deleted"]), member(gone[ref], g["edited"])
    added_new, added_edited = member(added[ref], g["new"]), member(added[ref], g["edited"])
    n_deleted, n_new = count(gone_deleted), count(added_new)
    n_edited = count(pc.and_(pc.invert(gone_deleted), gone_edited)) + count(pc.and_(pc.invert(added_new), added_edited))
    lost = gone.filter(pc.invert(pc.or_(gone_deleted, gone_edited)))
    extra = added.filter(pc.invert(pc.or_(added_new, added_edited)))
    n_lost, n_extra = lost.num_rows, extra.num_rows
    unv_keys = n_lost + n_extra if no_marker else 0  # a line added or removed under a document present on both sides
    n_lost, n_extra = (0, 0) if no_marker else (n_lost, n_extra)
    note = f"{n_deleted:,} deleted in source, {n_new:,} new, {n_edited:,} edited (lines of an edited header), " + (
        f"{unv_keys:,} unverifiable edit (no marker)" if no_marker else f"{n_lost:,} + {n_extra:,} UNEXPLAINED")
    rows.append({"column": "(keys)", "kind": "summary", "rows_differ": n_lost + n_extra + unv_keys, "unexplained": n_lost + n_extra,
                 "unverifiable": unv_keys, "note": note})
    say(f"   keys only on one side: {gone.num_rows:,} in the API file, {added.num_rows:,} in the trial: {note}")
    if unv_keys:
        for side, t in (("API", lost), ("trial", extra)):
            if t.num_rows:
                say(f"   unverifiable edit (no marker), only in the {side} file, first {SAMPLES}: " + "; ".join(
                    f"{key}={r[key]} ({ref}={r[ref]})" for r in t.slice(0, SAMPLES).select([key, ref]).to_pylist()))
    if n_lost or n_extra:
        why.append(f"keys only in one side, UNEXPLAINED: {n_lost:,} API, {n_extra:,} trial")
        for side, t in (("API", lost), ("trial", extra)):
            if t.num_rows:
                say(f"   UNEXPLAINED only in the {side} file, first 3: " + "; ".join(
                    f"{key}={r[key]}" + (f" ({ref}={r[ref]})" if line else "") for r in t.slice(0, 3).select([key, ref] if line else [key]).to_pylist()))
    cols = [c for c in common if c != key and c not in rules and c not in NOT_COMPARED]
    joined = api.select([key, *cols]).join(
        trial.select([key, *cols]).rename_columns([key, *(f"t__{c}" for c in cols)]), keys=key, join_type="inner")
    say(f"   joined on {key}: {joined.num_rows:,} rows in both")
    edited = member(joined[ref], g["edited"]) if ref in joined.column_names else member(joined[key], None)
    blind_cols = entry.get("marker_blind_columns") or []
    still = None  # rows whose two markers did not move; None = a marker is missing, so nothing is marker-blind
    marks = [m for m in ("updatecount", "lastmodified") if m in cols]  # a LASTMODIFIED table without updatecount has the one marker
    if blind_cols and (len(marks) == 2 or marks == ["lastmodified"]):
        still = pc.invert(pc.or_(*[differing(joined[m], joined[f"t__{m}"]) for m in marks]) if len(marks) == 2 else differing(joined[marks[0]], joined[f"t__{marks[0]}"]))
    blind_n, unv_n, any_unv = {}, {}, member(joined[key], None)
    any_edit = any_print = any_dec = any_un = any_blind = pa.array([False] * joined.num_rows, pa.bool_())  # immutable: or_ makes new arrays
    for c in cols:
        try:
            bad = differing(joined[c], joined[f"t__{c}"])
            if c in null_ok:  # the API never had a value here: nothing to compare
                api_null = pc.is_null(joined[c])
                legacy = count(api_null)
                bad = pc.and_(bad, pc.invert(api_null))
                rows.append({"column": c, "kind": "api_null", "api_null": legacy, "note": "API NULL (legacy import), not compared"})
                say(f"   {c}: API NULL (legacy import), {legacy:,} rows")
            dec = decoded_mask(joined[c], joined[f"t__{c}"], bad)
            if dec is not None:
                bad, any_dec = pc.and_(bad, pc.invert(dec)), pc.or_(any_dec, dec)
                rows.append({"column": c, "kind": "decoded", "rows_differ": count(dec), "note": "API side decoded (legacy import), not a difference"})
                say(f"   {c}: API side decoded (legacy import), {count(dec):,} rows")
            printed = pc.and_(bad, pc.fill_null(pc.greater(joined[f"t__{c}"], joined[c].cast(joined[f"t__{c}"].type)), False)) if c == "printcount" else None
            if printed is not None:
                bad, any_print = pc.and_(bad, pc.invert(printed)), pc.or_(any_print, printed)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
            rows.append({"column": c, "kind": "compared", "rows_differ": joined.num_rows, "note": "types cannot be compared"})
            why.append(f"{c}: types cannot be compared")
            continue
        by_edit = pc.and_(bad, edited)
        blind = pc.and_(pc.and_(bad, pc.invert(edited)), still) if c in blind_cols and still is not None else member(joined[key], None)
        unexplained = pc.and_(pc.and_(bad, pc.invert(edited)), pc.invert(blind))
        unverifiable = unexplained if no_marker else member(joined[key], None)  # nothing proves an edit: not UNEXPLAINED, but not explained either
        if no_marker:
            unexplained = member(joined[key], None)
        any_edit, any_un, any_blind = pc.or_(any_edit, by_edit), pc.or_(any_un, unexplained), pc.or_(any_blind, blind)
        any_unv = pc.or_(any_unv, unverifiable)
        n_ed, n_un, n_bl, n_pr, n_uv = count(by_edit), count(unexplained), count(blind), 0 if printed is None else count(printed), count(unverifiable)
        blind_n[c], unv_n[c] = n_bl, n_uv
        rows.append({"column": c, "kind": "compared", "rows_differ": n_ed + n_un + n_bl + n_pr + n_uv, "updatecount_changed": n_ed if known else "",
                     "printed": n_pr, "marker_blind": n_bl, "unverifiable": n_uv, "unexplained": n_un})
        if n_ed + n_un + n_bl + n_pr + n_uv:
            parts = [f"{n:,} {w}" for n, w in ((n_ed, "edited"), (n_pr, "printed since the API pull"), (n_bl, "marker-blind change"), (n_un, "UNEXPLAINED")) if n]
            ex = joined.filter(unexplained).slice(0, 3).select([key, c, f"t__{c}"]).to_pylist()
            if n_uv:
                parts.append(f"{n_uv:,} unverifiable edit (no marker) = {100 * n_uv / joined.num_rows:.1f}% of {joined.num_rows:,} joined rows"
                             + (", SYSTEMATIC, likely a rule defect" if 100 * n_uv > SYSTEMATIC_PCT * joined.num_rows else ""))
                ex = joined.filter(unverifiable).slice(0, SAMPLES).select([key, c, f"t__{c}"]).to_pylist()
            say(f"   {c}: {n_ed + n_un + n_bl + n_pr + n_uv:,} differ: {', '.join(parts)}" + "".join(
                f"; {key}={r[key]} API {cut(r[c])} trial {cut(r[f't__{c}'])}" for r in ex))
        trailing_space_evidence(api, key, c, joined, say)
        if c in null_ok:
            try:
                api_null_evidence(api, key, c, joined, say)
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
                pass  # types that cannot be compared are reported by the loop above
        if n_un:
            why.append(f"{c}: {n_un:,} rows differ, UNEXPLAINED")
    for c in sorted(set(null_ok) & set(cols)):
        r = entry["resolve"].get(c)
        if r and r["kind"] == "derive" and r["derive"]["op"] in ZERO_OPS:
            zero_report(entry, joined, c, say, rows)
    for c, kind in sorted(rules.items()):
        nulls = trial[c].null_count if c in t_cols else trial.num_rows
        rows.append({"column": c, "kind": f"rule: {kind}", "trial_null": nulls, "note": "column absent in the trial" if c not in t_cols else ""})
        say(f"   {c}: rule {kind}, not compared; {nulls:,} of {trial.num_rows:,} NULL in the trial")
    if no_marker:
        n_row = count(any_unv) + unv_keys
        system = [c for c, n in unv_n.items() if 100 * n > SYSTEMATIC_PCT * joined.num_rows]
        if system:
            why.append(f"REVIEW: SYSTEMATIC (over {SYSTEMATIC_PCT}% of {joined.num_rows:,} joined rows), likely a rule defect: "
                       + ", ".join(f"{c} {unv_n[c]:,}" for c in system))
        if n_row and 100 * n_row >= UNVERIFIABLE_PCT * joined.num_rows:
            why.append(f"REVIEW: {n_row:,} unverifiable rows (no marker, edits cannot be proven) are {100 * n_row / max(joined.num_rows, 1):.2f}% of "
                       f"{joined.num_rows:,} joined rows, limit {UNVERIFIABLE_PCT}%")
    say(f"   summary: edited {count(any_edit) + n_edited:,} | new {n_new:,} | deleted in source {n_deleted:,} | printed since the API pull "
        f"{count(any_print):,} | API side decoded (legacy import) {count(any_dec):,} | marker-blind change {count(any_blind):,}"
        + (f" ({', '.join(f'{c} {n:,}' for c, n in blind_n.items() if n)})" if any(blind_n.values()) else "") + (f" | unverifiable edit (no marker) {count(any_unv) + unv_keys:,}" if no_marker else "")
        + f" | UNEXPLAINED {count(any_un) + n_lost + n_extra:,}")
    return rows, why


def verdict(why):
    return "PASS (all explained)" if not why else "REVIEW" if all(x.startswith("REVIEW") for x in why) else "FAIL"


def run(a, storage, say=print):
    """Returns {table: [reasons it is not a PASS]}."""
    catalog = ec.load_catalog()
    tmap = fb_map.load_map(a.map, catalog)
    say(f"command: {readonly_io.command_line()}\n")
    out, heads = {}, {}
    null_ok = {x.strip() for x in (getattr(a, "api_null_ok", "") or "").split(",") if x.strip()}
    for name in [x.strip() for x in a.tables.split(",") if x.strip()]:
        if name not in tmap:
            out[name] = ["not a mapped table"]
            say(f"{name}: not a mapped table: skipped")
            continue
        if tmap[name].get("api_only"):  # a Firebird run never touches it: nothing to compare
            say(f"{name}: api_only in the map (stays on the API sync): not compared\n")
            continue
        api, trial = readonly_io.read_table(storage, a.api, name), readonly_io.read_table(storage, a.trial, name)
        if api is None or trial is None:
            out[name] = [f"no file {a.api if api is None else a.trial}/{name}.parquet"]
            say(f"{name}: {out[name][0]}")
            continue
        e = tmap[name]
        if not e["key"]:  # no key: the rows as multisets (a line without a key is read with its header, there is nothing to join on)
            rows, why = compare_multiset(name, e, api, trial, say, null_ok)
        else:
            parent = None
            if e["kind"] == "line":  # a line is explained by what happened to its header: read the header files too (read only)
                h = e["parent"]["table"]
                if h not in heads:
                    ha, ht = readonly_io.read_table(storage, a.api, h), readonly_io.read_table(storage, a.trial, h)
                    ok = ha is not None and ht is not None and tmap[h]["key"] in ha.column_names and tmap[h]["key"] in ht.column_names
                    heads[h] = classify(tmap[h], ha, ht) if ok else None
                parent = heads[h]
            rows, why = compare(name, e, api, trial, say, null_ok, parent, no_marker=tmap[e["parent"]["table"]]["marker"] is None if e["kind"] == "line" else e["marker"] is None)
        path = f"compare_{name}.csv"
        with open(path, "w", newline="") as f:
            w = csv.DictWriter(f, ["column", "kind", "api_type", "trial_type", "rows_differ", "updatecount_changed", "printed", "marker_blind", "unverifiable", "unexplained", "api_null", "trial_null", "note"])
            w.writeheader()
            w.writerows(rows)
        out[name] = why
        say(f"   wrote {path}\n   {name}: {verdict(why)}" + "".join(f"\n      - {w}" for w in why) + "\n")
    fail = [t for t, w in out.items() if any(not x.startswith("REVIEW") for x in w)]
    review = [t for t, w in out.items() if w and t not in fail]
    say("PASS (all explained)" if not fail and not review else
        "; ".join(([f"FAIL: UNEXPLAINED differences in {', '.join(fail)}"] if fail else []) + ([f"REVIEW: {', '.join(review)}"] if review else [])))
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
    out = run(a, readonly_io.open_storage(a))
    return 1 if any(x for w in out.values() for x in w if not x.startswith("REVIEW")) else 2 if any(out.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
