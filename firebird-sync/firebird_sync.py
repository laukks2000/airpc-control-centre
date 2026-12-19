"""Firebird -> erp_raw (Parquet on Azure Data Lake). Runs on Ninamaju's Windows server. Reads Firebird only.

  full         one historical load of the tables: writes the base files <table>.parquet (merge) and the state/cutoff
  incremental  every 5 minutes, APPEND ONLY: rows changed since the cutoff (LASTMODIFIED) and their lines go to ONE new
               file per table in erp_raw/_changes/, listed by ONE manifest per run. The base files are never read or
               rewritten. Databricks applies the manifests (engine/databricks_load.py apply_changes)
  reconcile    nightly: read every row, compare with base + committed changes, write differences and deletes the same way
  compact      nightly: fold the changes Databricks has already applied into the base files, drop old change files
               With apiTopUp on, an incremental run ends by filling the "api" columns of the keys it changed from the
               ERP API (off by default, capped per run and per day; see README)

Writes through erp_core.py (a copy of erp_sync.py's staging chunks, merge() and locks), so the base files are the ones
erp_sync writes. Deploy: this folder alone. See README.md.

    uv run python firebird_sync.py --config site.json full --tables salesorder
    uv run python firebird_sync.py --config site.json incremental
"""

import argparse
import base64
import csv
import datetime as dt
import decimal
import hashlib
import json
import os
import socket
import sys
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import changes
import erp_core as ec  # storage, locks, merge, types: no ERP call, nothing from engine/
import fb_map
import fb_source
from fb_source import Source, Stop

DEFAULTS = {"firebirdPort": 3050, "overlapSeconds": 600, "pageSize": 5000, "recheckDays": 1, "deleteGuardPct": 90,
            "erpRawPath": "erp_raw", "allowLiveRead": False, "timestampUtcOffsetHours": 0,
            "mapPath": "firebird_map.json", "changeRetentionDays": 7, "slowRunSeconds": 240,
            "apiTopUp": False, "apiMaxCallsPerRun": 30, "apiMaxCallsPerDay": 1500, "pauseSeconds": 2,
            "erpKeychainService": ""}
REQUIRED = ("firebirdHost", "firebirdDatabase", "readerUser", "storageAccount", "storageContainer")
MAX_PAGES = 1_000_000


class StateConflict(Exception):
    pass


# ---------------------------------------------------------------- config


def load_config(path):
    """site.json -> settings. No secrets in it: the reader password is stored by protect_reader.py."""
    with open(path) as f:
        cfg = {**DEFAULTS, **json.load(f)}
    missing = [k for k in REQUIRED if not cfg.get(k)]
    if missing:
        sys.exit(f"{path}: missing {missing}")
    if cfg["erpRawPath"].strip("/").lower().startswith("firebird_pilot"):
        sys.exit("erpRawPath must not be the pilot's folder: this sync never writes to firebird_pilot/.")
    if not cfg["mapPath"] or not os.path.isabs(cfg["mapPath"]):
        cfg["mapPath"] = os.path.join(HERE, cfg["mapPath"])
    return cfg


def to_utc(v, off=0.0):
    """An aware UTC datetime, the only form used inside. Firebird's datetimes are naive and server-local (UTC + `off` hours);
    anything with a zone (a "Z" or +08:00 epoch, a driver that returns aware values) is just converted."""
    if isinstance(v, str):
        v = dt.datetime.fromisoformat(v[:-1] + "+00:00" if v.endswith("Z") else v)
    if v.tzinfo is None:
        return (v - dt.timedelta(hours=off)).replace(tzinfo=dt.UTC)
    return v.astimezone(dt.UTC)


def utc_stamp(v, off=0.0):
    """The form state files keep for `last_full`: UTC, no zone, with a trailing Z (unchanged from before)."""
    return to_utc(v, off).replace(tzinfo=None).isoformat() + "Z"


def marker_scale(cfg):
    """(epoch, units per second, server UTC offset in hours) for LASTMODIFIED. Not guessed: the run refuses without it."""
    m = cfg.get("marker_epoch_tz")
    try:
        if not isinstance(m, dict) or m["unit"] not in ("s", "ms"):
            raise ValueError
        return to_utc(m["epoch"]), (1000 if m["unit"] == "ms" else 1), float(m["utcOffsetHours"])
    except (ValueError, KeyError, TypeError):
        sys.exit('marker_epoch_tz is missing or wrong. Set {"epoch": "<UTC time of marker 0, ISO>", "unit": "s"|"ms", '
                 '"utcOffsetHours": <server clock minus UTC>} after the DBA confirms what LASTMODIFIED counts.')


def marker_of(naive_server_time, cfg):
    """A Firebird CURRENT_TIMESTAMP in LASTMODIFIED's units."""
    epoch, per_sec, off = marker_scale(cfg)
    return int((to_utc(naive_server_time, off) - epoch).total_seconds() * per_sec)


def make_storage(cfg):
    """ADLS with an injected credential: a certificate on the server, the Azure CLI login on a developer machine."""
    from azure.identity import AzureCliCredential, CertificateCredential

    cert = [cfg.get(k) for k in ("storageTenantId", "storageClientId", "storageCertificatePath")]
    if any(cert) and not all(cert):
        sys.exit("storageTenantId, storageClientId and storageCertificatePath go together.")
    cred = CertificateCredential(cert[0], cert[1], certificate_path=cert[2]) if all(cert) else AzureCliCredential()
    return ec.AdlsStorage(cfg["storageAccount"], cfg["storageContainer"], cred)


# ---------------------------------------------------------------- types and the row hash


def typed_value(v, t, off, trim=True):
    """A Firebird value -> the erp_raw type `t` (the same conversion the API rows get, ec.convert). `trim` = the table's trim_trailing_spaces."""
    if isinstance(v, fb_source.RawBlob) and t == "STRING":
        return base64.b64encode(v).decode("ascii")  # what the API returns for a BLOB: the raw bytes, trailing NUL and all
    if isinstance(v, bytes):
        v = v.decode("utf-8", "replace")
    if isinstance(v, dt.datetime):
        if t == "DATE":
            return v.date()  # a calendar day is not an instant: no time zone moves it
        u = to_utc(v, off)
        if t == "STRING":
            return u.strftime("%Y-%m-%dT%H:%M:%S.000Z")  # the API's format; shortcut: milliseconds are always .000
        v = u
    elif isinstance(v, dt.date) and t == "STRING":
        v = v.isoformat()
    elif isinstance(v, str) and t == "STRING" and trim:
        v = v.rstrip(" ")  # CHAR columns come back padded with spaces; a trailing tab or newline is data (the API keeps it)
    return ec.convert(v, t)


def typed_row(raw, cols, off, bad, trim=True):
    out = {}
    for c in cols:
        try:
            out[c["name"]] = typed_value(raw.get(c["name"]), c["type"], off, trim)
        except OverflowError:
            raise OverflowError(f"{c['name']}: a value does not fit {c['type']}") from None
        except (ValueError, decimal.InvalidOperation, TypeError):
            out[c["name"]] = None
            bad[c["name"]] = bad.get(c["name"], 0) + 1
    return out


def _canon(v):
    if isinstance(v, decimal.Decimal):
        return format(v, "f")  # scale 10, as a string
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()
    return v


def _canon_row(row):
    return {k: _canon(v) for k, v in sorted(row.items()) if not k.startswith("_")}


def row_hash(head, lines):
    """sha256 of a document in erp_raw's types: header columns, plus every line (sorted), NULL as null, `_*` left out.

    One function for full, incremental and reconcile. Unlike the API hash it covers the lines, so a line-only edit
    changes it. It REPLACES the API hash: after the first full load every row carries this one.
    """
    body = {"h": _canon_row(head),
            "l": {t: sorted(json.dumps(_canon_row(r), sort_keys=True) for r in rows) for t, rows in sorted(lines.items())}}
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


# ---------------------------------------------------------------- one endpoint (a header table and its lines)


class Table:
    def __init__(self, endpoint, catalog, tmap, cfg, skip=()):
        """`skip` = line tables (erp_raw names) left out of this run: dropped from the spec, so they are not read, written or hashed."""
        full = catalog[endpoint]
        self.endpoint = endpoint
        self.api_only = [c["table"] for c in full["children"].values() if tmap[c["table"]].get("api_only")]  # map flag: left out like a skipped one, always
        gone = set(skip) | set(self.api_only)
        self.spec = {**full, "children": {cn: c for cn, c in full["children"].items() if c["table"] not in gone}}
        self.skipped = [c["table"] for c in full["children"].values() if c["table"] in skip]
        self.name, self.key = self.spec["table"], self.spec["key"]
        self.head = tmap[self.name]
        self.lines = {cn: tmap[c["table"]] for cn, c in self.spec["children"].items()}
        self.key_type = next(c["type"] for c in self.spec["columns"] if c["name"] == self.key)
        self.norm = str if self.key_type == "STRING" else int
        self.off = float(cfg["timestampUtcOffsetHours"])
        self.head_cols = fb_map.written(self.head, self.spec["columns"])  # dropped, api and carry columns are not written
        self.line_cols = {cn: fb_map.written(self.lines[cn], c["columns"]) for cn, c in self.spec["children"].items()}
        self.types = {self.name: {c["name"]: c["type"] for c in self.spec["columns"]},
                      **{c["table"]: {x["name"]: x["type"] for x in c["columns"]} for c in self.spec["children"].values()}}
        self.line_key = {c["table"]: next((k for k in ("dtlkey", "autokey") if k in self.types[c["table"]]), None)
                         for c in self.spec["children"].values()}


def joins(entry, rows, keys):
    """The header values a line table is read by: the header keys, or the values of parent.header_column (a stock item's lines link by its code)."""
    hc = entry["parent"].get("header_column")
    return keys if not hc else sorted({r[hc] for r in rows if r.get(hc) is not None}, key=str)


def read_page(src, t, fetch):
    """Firebird open: one page of headers and ALL their lines, plus the lookups the rules need, in one snapshot.
    Closed before anything goes to Azure."""
    with src.session() as s:
        rows = fetch(s)
        keys = [r[t.key] for r in rows if r.get(t.key) is not None]
        lines = {cn: s.lines(e, joins(e, rows, keys)) for cn, e in t.lines.items()} if keys else {}
        lk = {}
        for name, entry, data in [(t.name, t.head, rows)] + [(t.spec["children"][cn]["table"], e, lines.get(cn, [])) for cn, e in t.lines.items()]:
            for col, r in entry["resolve"].items():
                if r["kind"] == "lookup" and data:
                    cols = list(r["lookup"]["match"].values())
                    wanted = {tuple(fb_source.norm_match(x.get(c)) for c in cols) for x in data}
                    lk[(name, col)] = s.lookup(r["lookup"], {w for w in wanted if None not in w})
    return rows, lines, lk


def resolve_row(t, tname, entry, row, raw, lk, bad):
    """Fill the columns that have a derive, lookup or const rule (they are not read from Firebird)."""
    for col, r in entry["resolve"].items():
        typ = t.types[tname].get(col)
        if r["kind"] == "const":  # a column the catalog may not list: it joins the file as STRING, like any extra API field
            row[col] = ec.convert(r["const"], typ or "STRING")
        elif r["kind"] == "derive":
            try:
                seen = {**{h: raw.get(h) for h in entry["hidden"]}, **row}  # a dropped Firebird column is read, never written
                row[col] = ec.convert(fb_map.derive(r["derive"], seen), typ)
            except (ValueError, decimal.InvalidOperation, TypeError, OverflowError):
                row[col] = None
                bad[f"{col} (derive)"] = bad.get(f"{col} (derive)", 0) + 1
        elif r["kind"] == "lookup":
            m = r["lookup"]["match"]
            probe = tuple(fb_source.norm_match(raw.get(c)) for c in m.values())
            if None in probe:
                row[col] = None
                continue
            vals = lk.get((tname, col), {}).get(probe, [])
            if len(vals) == 1:
                row[col] = typed_value(vals[0], typ, t.off, entry["trim_trailing_spaces"])
            else:
                row[col] = None
                label = f"{col} (lookup: {'no match' if not vals else 'several matches'})"
                bad[label] = bad.get(label, 0) + 1


def visible(entry, cols):
    """`cols` without the Firebird-only columns the map drops (they were read only as input of a derive rule)."""
    return [c for c in cols if c["name"] not in entry["hidden"]]


def build(t, rows, lines, lk, bad):
    """(keys, headers, fresh hashes, detail) from raw rows: typed, rules applied, grouped by parent, hashed."""
    hcols = visible(t.head, ec.columns_for(rows, t.head_cols, []))
    kids = {}
    link = lambda v: t.norm(v).rstrip(" ") if t.norm is str else t.norm(v)  # a document and its lines meet on the key without CHAR padding, whatever each table keeps
    hcol = {cn: t.lines[cn]["parent"].get("header_column") for cn in t.spec["children"]}  # None: the line joins on the header's key
    joiner = {}
    for cn, cs in t.spec["children"].items():
        ccols = visible(t.lines[cn], ec.columns_for(lines.get(cn, []), t.line_cols[cn], []))
        pcol = t.lines[cn]["parent"]["column"]
        joiner[cn] = link if not hcol[cn] else (lambda v, c=hcol[cn]: str(v).rstrip(" ") if t.types[t.name][c] == "STRING" else int(v))
        for r in lines.get(cn, []):
            row = typed_row(r, ccols, t.off, bad, t.lines[cn]["trim_trailing_spaces"])
            resolve_row(t, cs["table"], t.lines[cn], row, r, lk, bad)
            if row.get(pcol) is not None:
                kids.setdefault((joiner[cn](row[pcol]), cn), []).append(row)
    headers, fresh, detail = {}, {}, {}
    for r in rows:
        h = typed_row(r, hcols, t.off, bad, t.head["trim_trailing_spaces"])
        resolve_row(t, t.name, t.head, h, r, lk, bad)
        if h.get(t.key) is None:
            bad["(no key)"] = bad.get("(no key)", 0) + 1
            continue
        k = t.norm(h[t.key])
        headers[k] = h
        detail[k] = {cn: kids.get((joiner[cn](k if not hcol[cn] else h[hcol[cn]]), cn), []) if not hcol[cn] or h.get(hcol[cn]) is not None else []
                     for cn in t.spec["children"]}
        fresh[k] = row_hash(h, {cn: detail[k][cn] for cn in detail[k]})
    return list(headers), headers, fresh, detail


def say_bad(t, bad, warnings):
    if bad:
        warnings.append(f"{t.name}: values stored as empty: {bad}")


def state_path(ecfg, t):
    return f"{ecfg['base_path']}/_state/{t.name}.json"


def read_state(storage, path):
    if not storage.exists(path):
        return None, None
    data, etag = storage.read_etag(path)
    return json.loads(data), etag


def save_state(storage, path, state, etag):
    """First time: create-if-absent. After: replace only if the file is still the one we read (If-Match)."""
    data = json.dumps(state, sort_keys=True).encode()
    if not (storage.create(path, data) if etag is None else storage.replace(path, data, etag)):
        raise StateConflict(f"{path} was changed by another writer: this table stops and keeps the old state.")


def keep_columns(t):
    """{table: [columns]} of the api and carry columns: Firebird has no value for them, the stored one is kept."""
    pairs = [(t.name, t.head)] + [(c["table"], e) for c, e in zip(t.spec["children"].values(), t.lines.values(), strict=True)]
    keep = {n: sorted(c for c, r in e["resolve"].items() if r["kind"] in ("api", "carry")) for n, e in pairs}
    return {n: cols for n, cols in keep.items() if cols}


def keep_sidecar(storage, ecfg, t):
    """Tell Databricks which columns of each base file it must never overwrite (api and carry ones: Firebird has no value)."""
    for tname, keep in keep_columns(t).items():
        storage.write(f"{changes.root(ecfg)}/_columns/{tname}.json", json.dumps({"keep": keep}).encode())


# ---------------------------------------------------------------- full: the historical load (base files, merge())


def handle(t, src, storage, ecfg, fetch, existing, seen, tally, warnings):
    """One page of a full load: read Firebird (then closed), drop rows whose hash is stored, stage the rest in Azure."""
    rows, lines, lk = read_page(src, t, fetch)
    if not rows:
        return rows
    bad = {}
    keys, headers, fresh, detail = build(t, rows, lines, lk, bad)
    say_bad(t, bad, warnings)
    seen.update(fresh)
    changed = [k for k in keys if existing.get(k) != fresh[k]]
    tally["read"] += len(keys)
    tally["lines"] += sum(len(v) for v in lines.values())
    tally["inserted"] += sum(k not in existing for k in changed)
    tally["updated"] += sum(k in existing for k in changed)
    tally["unchanged"] += len(keys) - len(changed)
    if changed:
        ec.save_chunk(storage, ecfg, t.spec, t.endpoint, changed, headers, fresh, detail, t.key_type,
                      dt.datetime.now(dt.UTC), warnings)
        existing.update({k: fresh[k] for k in changed})
        ec.write_lock(storage, f"{ec.staging_prefix(ecfg, t.endpoint)}/RUNNING")
    return rows


def scan_pages(t, n, tally, get_page, cursor_of):
    """Page until a short page. The cursor must strictly move on, or the run stops instead of looping."""
    cursor = None
    for _ in range(MAX_PAGES):
        rows = get_page(cursor)
        if rows:
            nxt = cursor_of(rows[-1])
            if nxt == cursor:
                raise RuntimeError(f"{t.name}: the page did not move past its cursor {cursor!r}: is the key unique?")
            cursor = nxt
        if len(rows) < n:
            return
        print(f"   {t.name}: {tally['read']:,} read", flush=True)
    raise RuntimeError(f"{t.name}: more than {MAX_PAGES} pages")


def sync_full(t, src, storage, cfg, ecfg):
    """The historical load (or a deliberate full re-load). The caller holds t's RUNNING lock. Returns the tally."""
    t0, n = time.time(), int(cfg["pageSize"])
    spath = state_path(ecfg, t)
    state, etag = read_state(storage, spath)
    state = state or {}
    with src.session() as s:  # U: read once, before any row
        u_naive = s.now()
    marker = t.head["marker"]
    u = marker_of(u_naive, cfg) if marker else None
    overlap = int(cfg["overlapSeconds"]) * marker_scale(cfg)[1]
    existing, _ = ec.stored_hashes(storage, ecfg, t.spec, t.norm)
    tally = {"read": 0, "lines": 0, "inserted": 0, "updated": 0, "unchanged": 0, "deleted": 0, "upserts": 0}
    warnings, seen = [], {}
    scan_pages(t, n, tally,
               lambda c: handle(t, src, storage, ecfg, lambda s, c=c: s.header_page(t.head, c, n), existing, seen, tally, warnings),
               lambda r: r[t.key])
    _, deleted, warn = ec.plan_changes(seen, existing, False, int(cfg["deleteGuardPct"]))
    if warn:
        warnings.append(warn)
    tally["deleted"] = len(deleted)
    # a failure here leaves the state untouched. carry/api columns: a key already in the file keeps its stored value, a new key gets NULL
    carried = {}
    ec.merge(storage, ecfg, t.spec, t.endpoint, deleted, t.key_type, keep=keep_columns(t), tally=carried)
    tally["carry"] = {n: v for n, v in carried.items() if v["cols"]}
    keep_sidecar(storage, ecfg, t)
    state = {**state, "last_full": utc_stamp(u_naive, marker_scale(cfg)[2]), "cutoff": None if u is None else u - overlap,
             "run_id": ec.RUN_ID, "mode": "full", "recent": {}}
    save_state(storage, spath, state, etag)
    tally["upserts"] = tally["inserted"] + tally["updated"]
    tally["seconds"] = round(time.time() - t0, 1)
    tally["warnings"] = warnings
    return tally


def run_full(t, src, storage, cfg, ecfg):
    """Under the table's RUNNING lock. Returns (tally | None when skipped because another run holds the lock)."""
    try:
        lock = ec.take_lock(storage, ecfg, t.endpoint)
    except ec.ErpApiError as e:
        print(f"-- {t.name}: skipped, another run holds the lock ({str(e)[:120]})")
        return None
    try:
        return sync_full(t, src, storage, cfg, ecfg)
    finally:
        ec.release_lock(storage, lock)


# ---------------------------------------------------------------- incremental and reconcile: append-only change files


META_H = [{"name": "_row_hash", "type": "STRING"}, {"name": "_synced_at", "type": "TIMESTAMP"},
          {"name": "_run_id", "type": "STRING"}, {"name": "_op", "type": "STRING"}]
META_L = [{"name": "_parent_key", "type": "BIGINT"}, {"name": "_synced_at", "type": "TIMESTAMP"},
          {"name": "_run_id", "type": "STRING"}, {"name": "_op", "type": "STRING"}]


def write_change_files(t, storage, ecfg, run_id, found, deleted, window, warnings):
    """The run's rows for one table as change files. `found` = {key: (header, detail, hash)}. Returns manifest entries."""
    now, files = dt.datetime.now(dt.UTC), []
    meta = {"_synced_at": now, "_run_id": run_id}
    hrows = [{**h, "_row_hash": hh, **meta, "_op": "upsert"} for h, _, hh in found.values()]
    hrows += [{t.key: k, **meta, "_op": "delete"} for k in deleted]
    cut = {"lo": window[0], "hi": window[1]}
    if not hrows:
        return files
    kids = {c["table"]: cn for cn, c in t.spec["children"].items()}
    cols = ec.columns_for(hrows, t.head_cols, META_H)
    ent = changes.write_data(storage, ecfg, t.name, run_id, ec.to_arrow(hrows, cols, warnings, t.name))
    files.append({**ent, "kind": "header", "endpoint": t.endpoint, "key": t.key, "cutoff": cut,
                  "children": {tb: {"key": t.line_key[tb]} for tb in kids}})
    for tb, cn in kids.items():
        lrows = [{**r, "_parent_key": k, **meta, "_op": "upsert"} for k, (_, d, _) in found.items() for r in d[cn]]
        if lrows:
            lcols = ec.columns_for(lrows, t.line_cols[cn], [{**m, "type": t.key_type} if m["name"] == "_parent_key" else m for m in META_L])
            ent = changes.write_data(storage, ecfg, tb, run_id, ec.to_arrow(lrows, lcols, warnings, tb))
            files.append({**ent, "kind": "line", "endpoint": t.endpoint, "parent": t.name, "key": t.line_key[tb], "cutoff": cut})
    return files


def collect_changes(mode, t, src, storage, cfg, ecfg, run_id, lock):
    """incremental | reconcile for one table, up to and including its change files. The caller holds the lock and
    commits the manifest. Returns (tally, pending): pending is None when there is nothing to commit (the state was saved)."""
    t0, n = time.time(), int(cfg["pageSize"])
    spath = state_path(ecfg, t)
    state, etag = read_state(storage, spath)
    if not state:
        raise Stop(f"{t.name}: no full load yet (no {spath}). Run `full` first.")
    with src.session() as s:  # U: read once, before any row
        u_naive = s.now()
    marker = t.head["marker"]
    u = marker_of(u_naive, cfg) if marker else None
    overlap = int(cfg["overlapSeconds"]) * marker_scale(cfg)[1]
    existing = changes.effective_hashes(storage, ecfg, t.spec, t.norm, state.get("compacted_through")) if mode == "reconcile" else None
    tally = {"read": 0, "lines": 0, "inserted": 0, "updated": 0, "unchanged": 0, "deleted": 0, "upserts": 0}
    warnings, seen, found, bad = [], {}, {}, {}
    recent = dict(state.get("recent") or {})  # {key: [hash, docdate, marker]} written by the last incremental runs
    since = (u_naive - dt.timedelta(days=int(cfg["recheckDays"]))).date()
    mcol = fb_map.erp_column(t.head, marker) if marker else None

    def page(fetch):
        rows, lines, lk = read_page(src, t, fetch)
        if rows:
            keys, headers, fresh, detail = build(t, rows, lines, lk, bad)
            seen.update(fresh)
            tally["read"] += len(keys)
            tally["lines"] += sum(len(v) for v in lines.values())
            for k in keys:
                dd = headers[k].get(t.head["date_column"]) if t.head.get("date_column") else None
                if existing is not None:  # reconcile: against base + committed changes
                    same = existing.get(k) == fresh[k]
                else:  # incremental: no stored hashes; `recent` holds the last hashes written for the overlap and re-check windows
                    same = (recent.get(str(k)) or [None])[0] == fresh[k]
                    recent[str(k)] = [fresh[k], dd.isoformat() if dd else "", headers[k].get(mcol) or 0]
                if same:
                    tally["unchanged"] += 1
                    continue
                found[k] = (headers[k], detail[k], fresh[k])
                if existing is not None:
                    tally["inserted" if k not in existing else "updated"] += 1
            ec.write_lock(storage, f"{ec.staging_prefix(ecfg, t.endpoint)}/RUNNING")
        return rows

    deleted, new = [], {**state, "run_id": run_id, "mode": mode}
    if mode == "incremental":
        lo = (state["cutoff"] or 0) - overlap
        if state.get("cutoff") is None:
            raise Stop(f"{t.name}: no cutoff in its state. Run `full` again.")
        scan_pages(t, n, tally, lambda c: page(lambda s, c=c: s.window_page(t.head, lo, u, c, n)), lambda r: (r[mcol], r[t.key]))
        if int(cfg["recheckDays"]) and t.head.get("date_column"):  # a line edited without touching the header's marker
            scan_pages(t, n, tally, lambda c: page(lambda s, c=c: s.dated_page(t.head, since, c, n)), lambda r: r[t.key])
        window = (lo, u)
        new["cutoff"] = u  # nothing below the old cutoff is lost: it was inside every earlier window
    else:
        scan_pages(t, n, tally, lambda c: page(lambda s, c=c: s.header_page(t.head, c, n)), lambda r: r[t.key])
        _, deleted, warn = ec.plan_changes(seen, existing, False, int(cfg["deleteGuardPct"]))
        if warn:
            warnings.append(warn)
        tally["deleted"] = len(deleted)
        window = (None, u)
        new.update({"last_full": utc_stamp(u_naive, marker_scale(cfg)[2]), "cutoff": None if u is None else u - overlap})
    say_bad(t, bad, warnings)
    tally["upserts"] = len(found)
    files = write_change_files(t, storage, ecfg, run_id, found, deleted, window, warnings)
    if mode == "incremental":  # forget what neither the next overlap window nor the re-check window can return
        new["recent"] = {k: v for k, v in recent.items() if v[1] >= since.isoformat() or v[2] >= u - overlap}
    tally["seconds"] = round(time.time() - t0, 1)
    tally["warnings"] = warnings
    tally["files"] = [f["path"] for f in files]
    if not files:  # nothing to publish: the cutoff may move now
        save_state(storage, spath, new, etag)
        return tally, None
    return tally, {"t": t, "spath": spath, "etag": etag, "state": new, "files": files, "lock": lock, "tally": tally}


def run_changes(mode, ts, src, storage, cfg, ecfg, run_id=None, say=print):
    """incremental | reconcile over several tables with ONE manifest for the whole run.
    Order: each table's data files, the manifest, then each table's cutoff. Returns [(Table, tally | None | Exception)];
    None = skipped because another run holds the table's lock."""
    run_id = run_id or changes.new_run_id()
    res, pend, t_run = [], [], time.time()
    if mode == "incremental":
        skipped = [t.name for t in ts if not t.head["marker"]]
        ts = [t for t in ts if t.head["marker"]]
        if skipped:
            say(f"{len(skipped)} tables have no LASTMODIFIED marker and are left to the nightly reconcile: {', '.join(skipped)}\n")
    for t in ts:
        try:
            lock = ec.take_lock(storage, ecfg, t.endpoint)
        except ec.ErpApiError as e:
            say(f"-- {t.name}: skipped, another run holds the lock ({str(e)[:120]})")
            res.append((t, None))
            continue
        try:
            tally, p = collect_changes(mode, t, src, storage, cfg, ecfg, run_id, lock)
        except Exception as ex:  # noqa: BLE001 - one bad table must not stop the rest; its files stay orphans, its state as it was
            ec.release_lock(storage, lock)
            res.append((t, ex))
            continue
        if p is None:
            ec.release_lock(storage, lock)
            res.append((t, tally))
        else:
            pend.append(p)
    if pend:
        try:
            files = [f for p in pend for f in p["files"]]
            meta = {"mode": mode, "map_version": cfg.get("_map_version"), "host": socket.gethostname()}
            name = changes.commit(storage, ecfg, run_id, files, meta)
        except Exception as ex:  # noqa: BLE001 - no manifest: the files are orphans, no cutoff moves
            for p in pend:
                ec.release_lock(storage, p["lock"])
                res.append((p["t"], ex))
            pend = []
        for p in pend:
            try:
                save_state(storage, p["spath"], p["state"], p["etag"])
                p["tally"]["manifest"] = name
                res.append((p["t"], p["tally"]))
            except Exception as ex:  # noqa: BLE001 - the manifest stands (its rows are applied); this table re-reads its window
                res.append((p["t"], ex))
            finally:
                ec.release_lock(storage, p["lock"])
    took = time.time() - t_run
    if took > float(cfg["slowRunSeconds"]):
        say(f"WARNING: this run took {took:.0f}s, more than {cfg['slowRunSeconds']}s: it may not fit its interval")
    return res


# ---------------------------------------------------------------- compact


def compact_tables(ts, storage, cfg, ecfg, say=print, now=None):
    """Fold the changes Databricks has applied into the base files, then delete old change files. Never folds a manifest
    that _applied.json does not cover. Returns [(Table, summary | None | Exception)]."""
    now = now or dt.datetime.now(dt.UTC)
    applied = changes.read_applied(storage, ecfg)
    if not applied:
        say("Databricks has applied no manifest yet (no _applied.json): nothing to compact.")
        return []
    last, res = applied["last"], []
    names = changes.manifest_names(storage, ecfg)
    docs = {n: changes.read_manifest(storage, ecfg, n) for n in names}
    for t in ts:
        try:
            lock = ec.take_lock(storage, ecfg, t.endpoint)
        except ec.ErpApiError:
            res.append((t, None))
            continue
        try:
            state, etag = read_state(storage, state_path(ecfg, t))
            if not state:
                res.append((t, None))
                continue
            through = state.get("compacted_through")
            mine = {tb for tb in [t.name, *t.line_key]}
            todo = [docs[n] for n in names if changes.seq_of(n) <= changes.seq_of(last) and (not through or changes.seq_of(n) > changes.seq_of(through))
                    and any(f["table"] in mine for f in docs[n]["files"])]
            if todo:
                out, keys = changes.fold(storage, ecfg, t.spec, todo, t.norm)
                for tb in [x for x in out if x != t.name] + [t.name]:  # lines first, header last
                    ec.write_parquet(storage, ec.current_path(ecfg, tb), out[tb])
                keep_sidecar(storage, ecfg, t)
                save_state(storage, state_path(ecfg, t), {**state, "compacted_through": last}, etag)
            gone = delete_old_files(storage, ecfg, docs, mine, last, int(cfg["changeRetentionDays"]), now)
            res.append((t, {"manifests": len(todo), "rows": len(keys) if todo else 0, "deleted_files": gone}))
        except Exception as ex:  # noqa: BLE001 - one table failing must not stop the others; its base file is as it was
            res.append((t, ex))
        finally:
            ec.release_lock(storage, lock)
    return res


def delete_old_files(storage, ecfg, docs, mine, last, days, now):
    """Change files of this endpoint that are folded (manifest <= last, applied) and older than `days`, plus orphans
    (in no manifest) older than `days`. The age of a file is the time in its run id. Returns how many were deleted."""
    cut = now - dt.timedelta(days=days)
    listed = {f["path"] for d in docs.values() for f in d["files"]}
    n = 0
    for name, d in docs.items():
        if changes.seq_of(name) <= changes.seq_of(last) and dt.datetime.fromisoformat(d["at"]) < cut:
            for f in d["files"]:
                if f["table"] in mine and storage.exists(f["path"]):
                    storage.delete(f["path"])
                    n += 1
    for tb in mine:
        for p in storage.list(f"{changes.root(ecfg)}/{tb}"):
            stamp = p.rsplit("/", 1)[-1].split("-", 1)[0]
            try:
                born = dt.datetime.strptime(stamp, "%Y%m%dT%H%M%S").replace(tzinfo=dt.UTC)
            except ValueError:
                continue
            if p not in listed and born < cut:
                storage.delete(p)
                n += 1
    return n


# ---------------------------------------------------------------- commands


def pick(tmap, wanted):
    eps = fb_map.endpoints(tmap)
    names = sorted(eps) if wanted.upper() == "ALL" else [x.strip().lower() for x in wanted.split(",") if x.strip()]
    unknown = [x for x in names if x not in eps]
    if unknown:
        sys.exit(f"Not in the map: {unknown}. Mapped: {', '.join(sorted(eps))}")
    return names


def tables_of(catalog, e, skip=(), tmap=None):
    """The header table of endpoint `e` and its line tables, without the skipped ones and (with `tmap`) the api_only ones."""
    return [e] + [c["table"] for c in catalog[e]["children"].values() if c["table"] not in skip and not (tmap and tmap[c["table"]].get("api_only"))]


def skip_lines(a, catalog, tmap):
    """The line tables named by --skip-lines (a set; empty without the option). Exits with a clear message before anything is read."""
    raw = [x.strip().lower() for x in (getattr(a, "skip_lines", "") or "").split(",") if x.strip()]
    if not raw:
        return set()
    if a.command != "full":
        sys.exit("--skip-lines is for `full` only.")
    asked = {x.strip().lower() for x in a.tables.split(",")}
    for x in raw:
        if x in asked:
            sys.exit(f"--skip-lines {x}: it is named in --tables. A table that is loaded cannot be skipped.")
    headers = {catalog[e]["table"] for e in pick(tmap, a.tables)}
    for x in raw:
        if x not in tmap:
            sys.exit(f"--skip-lines {x}: not a mapped table.")
        if tmap[x]["kind"] != "line":
            sys.exit(f"--skip-lines {x}: not a line table (kind {tmap[x]['kind']}). Only line tables can be skipped.")
        if tmap[x]["parent"]["table"] not in headers:
            sys.exit(f"--skip-lines {x}: its header {tmap[x]['parent']['table']} is not among the requested --tables.")
    return set(raw)


def reports_for(src, tmap, names, catalog, skip=()):
    """{table: report} for the header and line tables of `names`. One short connection."""
    out = {}
    with src.session() as s:
        for e in names:
            for tb in tables_of(catalog, e, skip, tmap):
                out[tb] = {**fb_map.report_one(tmap[tb], s.columns(tmap[tb])), "blobs": sorted(s.blob_columns(tmap[tb]))}
    return out


def write_report_csv(path, tmap, reps):
    """One row per mapped table: what Firebird lacks, what has a rule, what to verify. Column names only, no data."""
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["table", "firebird_table", "kind", "marker", "table_verify", "missing_no_rule", "resolved",
                    "rules_to_verify", "extra_in_firebird", "problems", "blob_columns"])
        for tb in sorted(reps):
            e, r = tmap[tb], reps[tb]
            w.writerow([tb, e["firebird_table"], e["kind"], e["marker"] or "", "yes" if e["verify"] else "",
                        " ".join(r["missing"]), " ".join(f"{c}:{k}" for c, k in r["resolved"].items()),
                        " ".join(r["verify"]), " ".join(r["extra"]), "; ".join(r["problems"]), " ".join(r.get("blobs", []))])


def show(t, mode, r):
    print(f"   {t.name}: read {r['read']:,} (+{r['lines']:,} lines) | " + (
        f"inserted {r['inserted']:,} | updated {r['updated']:,} | unchanged {r['unchanged']:,}" if mode in ("full", "reconcile")
        else f"upserts {r['upserts']:,} | unchanged {r['unchanged']:,}") + f" | deleted {r['deleted']:,} | {r['seconds']}s"
          + (f" | {r['manifest']}" if r.get("manifest") else ""))
    for n, v in r.get("carry", {}).items():  # what full did with the columns Firebird cannot fill
        print(f"   {n}: carry/api columns {', '.join(v['cols'])}: kept the stored value on {v['kept']:,} of {v['rows']:,} rows written, "
              f"NULL on the other {v['rows'] - v['kept']:,} (new keys, or no stored file)")
    for w in r["warnings"]:
        print("   WARNING:", w)


def show_traceback(ex):
    """Where it failed: the call chain only (file, line, function, source line), never the values in the exception."""
    print("   traceback (no values):")
    print("".join("   " + ln for ln in traceback.format_tb(ex.__traceback__)).rstrip())


def command(a, cfg, catalog, tmap, src, storage):
    skip = skip_lines(a, catalog, tmap)
    names = pick(tmap, a.tables)
    if skip:
        print(f"skipped line tables (stay on the API sync): {', '.join(sorted(skip))}")
    if a.command == "full":
        api = sorted(c["table"] for e in names for c in catalog[e]["children"].values() if tmap[c["table"]].get("api_only"))
        if api:
            print(f"api_only line tables (map flag; stay on the API sync, not read, written or hashed): {', '.join(api)}")
    ecfg = {"base_path": cfg["erpRawPath"]}
    if a.command != "full" and a.tables.upper() == "ALL":  # a table waits for its full load: not a failure every tick
        waiting = [e for e in names if not storage.exists(state_path(ecfg, Table(e, catalog, tmap, cfg)))]
        names = [e for e in names if e not in waiting]
        if waiting:
            print(f"{len(waiting)} tables have no full load yet and are left out: {', '.join(waiting)}\n")
    allow_verify = getattr(a, "allow_verify", False)
    if allow_verify:  # checked before anything is read
        if a.command != "full":
            print("--allow-verify is for `full` only.")
            return 2
        if cfg["erpRawPath"].strip("/\\").lower() == "erp_raw":  # also "erp_raw/" and "ERP_RAW": a spelling must not get around it
            print("verify tables load into a scratch folder only; promote after compare_full PASS and after removing the flag")
            return 2
    if a.command == "full":
        reps = reports_for(src, tmap, names, catalog, skip)  # a skipped line table is not read: no report, no gate
        tabs = [tb for e in names for tb in tables_of(catalog, e, skip, tmap)]
        accept = {x.strip() for x in a.accept_missing.split(",") if x.strip()}
        accept |= {c["table"] for e in accept if e in catalog for c in catalog[e]["children"].values()}  # its lines too
        why = fb_map.gate(tmap, reps, tabs, accept, allow_verify)
        if why:
            print("The full load did not start:\n  " + "\n  ".join(why))
            return 2
        if allow_verify:
            flagged = [f"{t} ({'table' if tmap[t]['verify'] else 'rules: ' + ', '.join(sorted(c for c, r in tmap[t]['resolve'].items() if r['verify']))})"
                       for t in tabs if tmap[t]["verify"] or any(r["verify"] for r in tmap[t]["resolve"].values())]
            print(f"--allow-verify: into {cfg['erpRawPath']} (a scratch folder), verify tables being loaded: {', '.join(flagged) or 'none'}")
    if a.keep_dropped:
        if a.command != "full" or "trial" not in cfg["erpRawPath"].lower():
            print("--keep-dropped is for `full` into a trial folder only: erpRawPath must contain 'trial' (e.g. erp_raw_trial).")
            return 2
        for e in tmap.values():  # read AND written as plain extra columns; derive rules read them from the row
            e["drop"], e["hidden"] = [], frozenset()
        print(f"--keep-dropped: the Firebird-only columns are written into {cfg['erpRawPath']}. That folder is not 1:1 with the API.")
    ts = [Table(e, catalog, tmap, cfg, skip) for e in names]
    failed = 0
    if a.command == "full":
        loaded = []
        for t in ts:
            print(f"-> {t.name} (full) ...", flush=True)
            try:
                r = run_full(t, src, storage, cfg, ecfg)
            except (Stop, StateConflict) as ex:
                print(f"   STOPPED: {ex}")
                failed += 1
                continue
            except Exception as ex:  # noqa: BLE001 - one bad table must not stop the rest; the state stays as it was
                print(f"   FAILED: {type(ex).__name__}: {str(ex)[:300]}")
                show_traceback(ex)
                failed += 1
                continue
            if r:
                show(t, "full", r)
                loaded.append(t)
        for t in loaded:
            if t.skipped:
                print(f"NOTE {t.name}: its row hash covers only the loaded lines and will change once the skipped lines ({', '.join(t.skipped)}) "
                      f"are included later; its stored rows will then be re-written.")
        return 1 if failed else 0
    if a.command == "compact":
        for t, r in compact_tables(ts, storage, cfg, ecfg):
            if isinstance(r, Exception):
                print(f"-> {t.name}: FAILED {type(r).__name__}: {str(r)[:300]}")
                failed += 1
            elif r:
                print(f"-> {t.name}: folded {r['manifests']} manifests ({r['rows']} rows), deleted {r['deleted_files']} old files")
        return 1 if failed else 0
    cfg = {**cfg, "_map_version": map_version(cfg)}
    for t, r in run_changes(a.command, ts, src, storage, cfg, ecfg):
        if isinstance(r, Exception):
            print(f"-> {t.name} ({a.command}) {'STOPPED' if isinstance(r, (Stop, StateConflict)) else 'FAILED'}: {type(r).__name__}: {str(r)[:300]}")
            if not isinstance(r, (Stop, StateConflict)):
                show_traceback(r)
            failed += 1
        elif r:
            print(f"-> {t.name} ({a.command})")
            show(t, a.command, r)
    if cfg["apiTopUp"] and a.command == "incremental":
        import api_topup

        failed += api_topup.run(ts, storage, cfg, ecfg)
    return 1 if failed else 0


def map_version(cfg):
    with open(cfg["mapPath"], "rb") as f:
        raw = f.read()
    return f"{json.loads(raw).get('version')}:{hashlib.sha256(raw).hexdigest()[:12]}"


def main(argv=None):
    p = argparse.ArgumentParser(description="Firebird -> erp_raw. Reads Firebird only.", allow_abbrev=False)
    p.add_argument("command", nargs="?", choices=["full", "incremental", "reconcile", "compact"])
    p.add_argument("--config", default=os.path.join(HERE, "site.json"), help="site.json (default: next to this file)")
    p.add_argument("--tables", default="ALL", help="ALL or a comma list of erp_raw tables")
    p.add_argument("--accept-missing", default="", metavar="TABLES",
                   help="full: tables whose erp_raw columns missing in Firebird (and with no resolve rule) were read in --map-report and accepted")
    p.add_argument("--skip-lines", default="", metavar="TABLE[,TABLE]",
                   help="full: line tables (erp_raw names) whose header is in --tables, left out: not read, not written, not in the header's row hash")
    p.add_argument("--allow-verify", action="store_true",
                   help="full: tables marked verify load too, into a scratch erpRawPath only (refused when it is erp_raw). "
                        "Promote a table that passed compare_full by removing its verify flag from the map, never with this flag")
    p.add_argument("--keep-dropped", action="store_true",
                   help="full, trial only (erpRawPath must contain 'trial'): also WRITE the Firebird-only columns the map drops, "
                        "so verify_rules.py --inputs can read them. Never for the real erp_raw")
    p.add_argument("--map-report", action="store_true", help="per table: erp_raw columns missing in Firebird and the reverse. Writes nothing to Azure")
    p.add_argument("--all", action="store_true", help="with --map-report: every mapped table, also written to --csv")
    p.add_argument("--csv", default="map-report.csv", help="with --map-report --all: where to write the CSV")
    p.add_argument("--check-map", action="store_true", help="validate the map only, offline")
    a = p.parse_args(argv)
    catalog = ec.load_catalog()
    if a.check_map:
        path = load_config(a.config)["mapPath"] if os.path.exists(a.config) else os.path.join(HERE, DEFAULTS["mapPath"])
        tmap = fb_map.load_map(path, catalog)
        left = sorted(set(fb_map.catalog_tables(catalog)) - set(tmap))
        print(f"map OK: {len(tmap)} tables. verify: {sorted(t for t, e in tmap.items() if e['verify'])}")
        print(f"rules: {sum(len(e['resolve']) for e in tmap.values())} resolve rules in {sum(bool(e['resolve']) for e in tmap.values())} tables")
        print(f"not in the map (stay on the API sync): {left}")
        todo = sorted(t for t, e in tmap.items() if fb_map.filter_todo(e))
        pend = fb_map.pending_rules(tmap)
        print(f"\nrules still marked verify ({sum(len(x[3]) for x in pend)} table columns; they do not block a full load):")
        for col, text, need, tabs in pend:
            print(f"  {col}: {text}\n      needs: {need}\n      in {len(tabs)}: {', '.join(tabs)}")
        if todo:
            print(f"\nREFUSED: the row filter of {len(todo)} tables still says TODO; a full load refuses them until it is set (fb_discover.py --distinct):")
            for t in todo:
                print(f"  {t}: {tmap[t]['firebird_table']} where {tmap[t]['filter']['column']} = TODO")
            cols = sorted({f"{tmap[t]['firebird_table']}.{tmap[t]['filter']['column']}" for t in todo})
            print(f"\nTo see the values, run on the computer cleared to read Firebird:\n  python fb_discover.py --config site.json --distinct {','.join(cols)}")
            return 2
        return 0
    if not a.command and not a.map_report:
        p.error("give a command (full, incremental, reconcile, compact) or --map-report")
    cfg = load_config(a.config)
    if cfg["allowLiveRead"] is not True and (a.map_report or a.command != "compact"):
        sys.exit("allowLiveRead is not true in the config: this computer is not cleared to read Firebird.")
    tmap = fb_map.load_map(cfg["mapPath"], catalog)
    if a.command == "compact":  # reads Azure only
        return command(a, cfg, catalog, tmap, None, make_storage(cfg))
    src = Source(cfg)
    try:
        if a.map_report:
            names = sorted(fb_map.endpoints(tmap)) if a.all else pick(tmap, a.tables)
            reps = reports_for(src, tmap, names, catalog)
            for tb, r in reps.items():
                print(fb_map.format_report(tb, tmap[tb], r))
            if a.all:
                write_report_csv(a.csv, tmap, reps)
                print(f"\nwrote {a.csv}: {len(reps)} tables")
            return 0
        marker_scale(cfg)  # after --map-report: that report is what helps the DBA answer this
        return command(a, cfg, catalog, tmap, src, make_storage(cfg))
    except Stop as ex:
        sys.exit(f"STOPPED: {ex}")
    finally:
        src.close()


if __name__ == "__main__":
    sys.exit(main())
