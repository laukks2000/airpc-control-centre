"""Firebird -> erp_raw (Parquet on Azure Data Lake). Runs on Ninamaju's Windows server. Reads Firebird only.

  full         one historical load of the tables, each under its RUNNING lock; saves state/<table>.json
  incremental  every 5-10 minutes: rows changed since the saved cutoff (LASTMODIFIED), their lines re-read with them
  reconcile    nightly: read every row, compare hashes, catch what the marker misses (NULL markers, deletes)

Writes through erp_sync.py's own code (staging chunks, merge(), locks), so the files are the ones erp_sync writes.
Deploy: this folder + engine/erp_sync.py, engine/customer.py, engine/erp_catalog.json. See README.md.

    uv run python firebird_sync.py --config site.json full --tables salesorder --accept-missing salesorder
    uv run python firebird_sync.py --config site.json incremental
"""

import argparse
import datetime as dt
import decimal
import hashlib
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "engine"))  # erp_sync.py, customer.py, erp_catalog.json
sys.path.insert(0, HERE)

import erp_sync as es  # imports requests, never calls the ERP API
import fb_map
from fb_source import Source, Stop

DEFAULTS = {"firebirdPort": 3050, "overlapSeconds": 600, "pageSize": 5000, "recheckDays": 1, "deleteGuardPct": 90,
            "erpRawPath": "erp_raw", "allowLiveRead": False, "timestampUtcOffsetHours": 0,
            "mapPath": "firebird_map.json"}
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


def marker_scale(cfg):
    """(epoch, units per second, server UTC offset in hours) for LASTMODIFIED. Not guessed: the run refuses without it."""
    m = cfg.get("marker_epoch_tz")
    try:
        if not isinstance(m, dict) or m["unit"] not in ("s", "ms"):
            raise ValueError
        return dt.datetime.fromisoformat(m["epoch"]), (1000 if m["unit"] == "ms" else 1), float(m["utcOffsetHours"])
    except (ValueError, KeyError, TypeError):
        sys.exit('marker_epoch_tz is missing or wrong. Set {"epoch": "<UTC time of marker 0, ISO>", "unit": "s"|"ms", '
                 '"utcOffsetHours": <server clock minus UTC>} after the DBA confirms what LASTMODIFIED counts.')


def marker_of(naive_server_time, cfg):
    """A Firebird CURRENT_TIMESTAMP in LASTMODIFIED's units."""
    epoch, per_sec, off = marker_scale(cfg)
    return int((naive_server_time - dt.timedelta(hours=off) - epoch).total_seconds() * per_sec)


def make_storage(cfg):
    """ADLS with an injected credential: a certificate on the server, the Azure CLI login on a developer machine."""
    from azure.identity import AzureCliCredential, CertificateCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    cert = [cfg.get(k) for k in ("storageTenantId", "storageClientId", "storageCertificatePath")]
    if any(cert) and not all(cert):
        sys.exit("storageTenantId, storageClientId and storageCertificatePath go together.")
    cred = CertificateCredential(cert[0], cert[1], certificate_path=cert[2]) if all(cert) else AzureCliCredential()
    st = es.AdlsStorage.__new__(es.AdlsStorage)  # erp_sync's storage code, minus its hard-wired login
    st.where = f"abfss://{cfg['storageContainer']}@{cfg['storageAccount']}.dfs.core.windows.net"
    st.credential = cred
    svc = DataLakeServiceClient(f"https://{cfg['storageAccount']}.dfs.core.windows.net", credential=cred)
    st.fs = svc.get_file_system_client(cfg["storageContainer"])
    return st


# ---------------------------------------------------------------- types and the row hash


def typed_value(v, t, off):
    """A Firebird value -> the erp_raw type `t` (the same conversion the API rows get, es.convert)."""
    if isinstance(v, bytes):
        v = v.decode("utf-8", "replace")
    if isinstance(v, dt.datetime):
        u = v.astimezone(dt.UTC) if v.tzinfo else v.replace(tzinfo=dt.UTC) - dt.timedelta(hours=off)
        if t == "STRING":
            return u.strftime("%Y-%m-%dT%H:%M:%S.000Z")  # the API's format; shortcut: milliseconds are always .000
        v = u
    elif isinstance(v, dt.date) and t == "STRING":
        v = v.isoformat()
    elif isinstance(v, str) and t == "STRING":
        v = v.rstrip()  # CHAR columns come back padded
    return es.convert(v, t)


def typed_row(raw, cols, off, bad):
    out = {}
    for c in cols:
        try:
            out[c["name"]] = typed_value(raw.get(c["name"]), c["type"], off)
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
    def __init__(self, endpoint, catalog, tmap, cfg):
        self.endpoint, self.spec = endpoint, catalog[endpoint]
        self.name, self.key = self.spec["table"], self.spec["key"]
        self.head = tmap[self.name]
        self.lines = {cn: tmap[c["table"]] for cn, c in self.spec["children"].items()}
        self.key_type = next(c["type"] for c in self.spec["columns"] if c["name"] == self.key)
        self.norm = str if self.key_type == "STRING" else int
        self.off = float(cfg["timestampUtcOffsetHours"])


def read_page(src, t, fetch):
    """Firebird open: one page of headers and ALL their lines, in one snapshot. Closed before anything goes to Azure."""
    with src.session() as s:
        rows = fetch(s)
        keys = [r[t.key] for r in rows if r.get(t.key) is not None]
        lines = {cn: s.lines(e, keys) for cn, e in t.lines.items()} if keys else {}
    return rows, lines


def build(t, rows, lines, bad):
    """(keys, headers, fresh hashes, detail) from raw rows: typed, grouped by parent, hashed."""
    hcols = es.columns_for(rows, t.spec["columns"], [])
    kids = {}
    for cn, cs in t.spec["children"].items():
        ccols = es.columns_for(lines.get(cn, []), cs["columns"], [])
        pcol = t.lines[cn]["parent"]["column"]
        for r in lines.get(cn, []):
            row = typed_row(r, ccols, t.off, bad)
            if row.get(pcol) is not None:
                kids.setdefault((t.norm(row[pcol]), cn), []).append(row)
    headers, fresh, detail = {}, {}, {}
    for r in rows:
        h = typed_row(r, hcols, t.off, bad)
        if h.get(t.key) is None:
            bad["(no key)"] = bad.get("(no key)", 0) + 1
            continue
        k = t.norm(h[t.key])
        headers[k] = h
        detail[k] = {cn: kids.get((k, cn), []) for cn in t.spec["children"]}
        fresh[k] = row_hash(h, {cn: detail[k][cn] for cn in detail[k]})
    return list(headers), headers, fresh, detail


def handle(t, src, storage, ecfg, fetch, existing, seen, tally, warnings):
    """One page: read Firebird (then closed), drop rows whose hash is stored, stage the rest in Azure. Returns the rows."""
    rows, lines = read_page(src, t, fetch)
    if not rows:
        return rows
    bad = {}
    keys, headers, fresh, detail = build(t, rows, lines, bad)
    if bad:
        warnings.append(f"{t.name}: values that did not fit their type (stored as empty): {bad}")
    seen.update(fresh)
    changed = [k for k in keys if existing.get(k) != fresh[k]]
    tally["read"] += len(keys)
    tally["lines"] += sum(len(v) for v in lines.values())
    tally["inserted"] += sum(k not in existing for k in changed)
    tally["updated"] += sum(k in existing for k in changed)
    tally["unchanged"] += len(keys) - len(changed)
    if changed:
        es.save_chunk(storage, ecfg, t.spec, t.endpoint, changed, headers, fresh, detail, t.key_type,
                      dt.datetime.now(dt.UTC), warnings)
        existing.update({k: fresh[k] for k in changed})  # a key met again in this run (re-check) is not staged twice
        es.write_lock(storage, f"{es.staging_prefix(ecfg, t.endpoint)}/RUNNING")
    return rows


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


def sync_table(mode, t, src, storage, cfg, ecfg):
    """mode: full | reconcile | incremental. Returns the tally. The caller holds t's RUNNING lock."""
    t0, n = time.time(), int(cfg["pageSize"])
    spath = state_path(ecfg, t)
    state, etag = read_state(storage, spath)
    state = state or {}
    if mode != "full" and not state:
        raise Stop(f"{t.name}: no full load yet (no {spath}). Run `full` first.")
    with src.session() as s:  # U: read once, before any row
        u_naive = s.now()
    marker = t.head["marker"]
    u = marker_of(u_naive, cfg) if marker else None
    overlap = int(cfg["overlapSeconds"]) * marker_scale(cfg)[1]
    existing, _ = es.stored_hashes(storage, ecfg, t.spec, t.norm)
    tally = {"read": 0, "lines": 0, "inserted": 0, "updated": 0, "unchanged": 0, "deleted": 0}
    warnings, seen, deleted = [], {}, []
    key = t.key

    def scan(fetch, cursor_of):
        """Page until a short page. The cursor must strictly move on, or the run stops instead of looping."""
        cursor = None
        for _ in range(MAX_PAGES):
            rows = handle(t, src, storage, ecfg, lambda s, c=cursor: fetch(s, c), existing, seen, tally, warnings)
            if rows:
                nxt = cursor_of(rows[-1])
                if nxt == cursor:
                    raise RuntimeError(f"{t.name}: the page did not move past its cursor {cursor!r}: is the key unique?")
                cursor = nxt
            if len(rows) < n:
                return
            print(f"   {t.name}: {tally['read']:,} read", flush=True)
        raise RuntimeError(f"{t.name}: more than {MAX_PAGES} pages")

    if mode == "incremental" and marker and state.get("cutoff") is not None:
        lo, mcol = state["cutoff"] - overlap, fb_map.erp_column(t.head, marker)
        scan(lambda s, c: s.window_page(t.head, lo, u, c, n), lambda r: (r[mcol], r[key]))
        recheck = int(cfg["recheckDays"])
        if recheck and t.head.get("date_column"):  # a line edited without touching the header's marker
            since = (u_naive - dt.timedelta(days=recheck)).date()
            scan(lambda s, c: s.dated_page(t.head, since, c, n), lambda r: r[key])
        state = {**state, "cutoff": u}  # nothing below the old cutoff is lost: it was inside every earlier window
    else:  # a read of the whole table
        scan(lambda s, c: s.header_page(t.head, c, n), lambda r: r[key])
        if mode != "incremental":  # a no-marker table read in full each tick must not delete: only full and reconcile do
            _, deleted, warn = es.plan_changes(seen, existing, False, int(cfg["deleteGuardPct"]))
            if warn:
                warnings.append(warn)
            tally["deleted"] = len(deleted)
            utc = u_naive - dt.timedelta(hours=marker_scale(cfg)[2])
            state = {**state, "last_full": utc.isoformat() + "Z", "cutoff": None if u is None else u - overlap}
    es.merge(storage, ecfg, t.spec, t.endpoint, deleted, t.key_type)  # a failure here leaves the state untouched
    save_state(storage, spath, {**state, "run_id": es.RUN_ID, "mode": mode}, etag)
    tally["seconds"] = round(time.time() - t0, 1)
    tally["warnings"] = warnings
    return tally


def run_table(mode, t, src, storage, cfg, ecfg):
    """Under the table's RUNNING lock. Returns (tally | None when skipped because another run holds the lock)."""
    try:
        lock = es.take_lock(storage, ecfg, t.endpoint)
    except es.ErpApiError as e:
        print(f"-- {t.name}: skipped, another run holds the lock ({str(e)[:120]})")
        return None
    try:
        return sync_table(mode, t, src, storage, cfg, ecfg)
    finally:
        es.release_lock(storage, lock)


# ---------------------------------------------------------------- commands


def pick(tmap, wanted):
    eps = fb_map.endpoints(tmap)
    names = sorted(eps) if wanted.upper() == "ALL" else [x.strip().lower() for x in wanted.split(",") if x.strip()]
    unknown = [x for x in names if x not in eps]
    if unknown:
        sys.exit(f"Not in the map: {unknown}. Mapped: {', '.join(sorted(eps))}")
    return names


def reports_for(src, tmap, names, catalog):
    """{table: report} for the header and line tables of `names`. One short connection."""
    out = {}
    with src.session() as s:
        for e in names:
            for tb in [e] + [c["table"] for c in catalog[e]["children"].values()]:
                out[tb] = fb_map.report_one(tmap[tb], s.columns(tmap[tb]))
    return out


def command(a, cfg, catalog, tmap, src, storage):
    names = pick(tmap, a.tables)
    ecfg = {"base_path": cfg["erpRawPath"]}
    if a.command != "full" and a.tables.upper() == "ALL":  # a table waits for its full load: not a failure every tick
        waiting = [e for e in names if not storage.exists(state_path(ecfg, Table(e, catalog, tmap, cfg)))]
        names = [e for e in names if e not in waiting]
        if waiting:
            print(f"{len(waiting)} tables have no full load yet and are left out: {', '.join(waiting)}\n")
    if a.command == "full":
        reps = reports_for(src, tmap, names, catalog)
        tabs = [tb for e in names for tb in [e] + [c["table"] for c in catalog[e]["children"].values()]]
        accept = {x.strip() for x in a.accept_missing.split(",") if x.strip()}
        accept |= {c["table"] for e in accept if e in catalog for c in catalog[e]["children"].values()}  # its lines too
        why = fb_map.gate(tmap, reps, tabs, accept)
        if why:
            print("The full load did not start:\n  " + "\n  ".join(why))
            return 2
    failed = 0
    for e in names:
        t = Table(e, catalog, tmap, cfg)
        print(f"-> {t.name} ({a.command}) ...", flush=True)
        try:
            r = run_table(a.command, t, src, storage, cfg, ecfg)
        except (Stop, StateConflict) as ex:
            print(f"   STOPPED: {ex}")
            failed += 1
            continue
        except Exception as ex:  # noqa: BLE001 - one bad table must not stop the rest; the state stays as it was
            print(f"   FAILED: {type(ex).__name__}: {str(ex)[:300]}")
            failed += 1
            continue
        if r:
            print(f"   {t.name}: read {r['read']:,} (+{r['lines']:,} lines) | inserted {r['inserted']:,} | updated "
                  f"{r['updated']:,} | unchanged {r['unchanged']:,} | deleted {r['deleted']:,} | {r['seconds']}s")
            for w in r["warnings"]:
                print("   WARNING:", w)
    return 1 if failed else 0


def main(argv=None):
    p = argparse.ArgumentParser(description="Firebird -> erp_raw. Reads Firebird only.", allow_abbrev=False)
    p.add_argument("command", nargs="?", choices=["full", "incremental", "reconcile"])
    p.add_argument("--config", default=os.path.join(HERE, "site.json"), help="site.json (default: next to this file)")
    p.add_argument("--tables", default="ALL", help="ALL or a comma list of erp_raw tables")
    p.add_argument("--accept-missing", default="", metavar="TABLES",
                   help="full: tables whose erp_raw columns missing in Firebird were read in --map-report and accepted")
    p.add_argument("--map-report", action="store_true", help="per table: erp_raw columns missing in Firebird and the reverse. Writes nothing")
    p.add_argument("--check-map", action="store_true", help="validate the map only, offline")
    a = p.parse_args(argv)
    catalog = es.load_catalog()
    if a.check_map:
        path = load_config(a.config)["mapPath"] if os.path.exists(a.config) else os.path.join(HERE, DEFAULTS["mapPath"])
        tmap = fb_map.load_map(path, catalog)
        left = sorted(set(fb_map.catalog_tables(catalog)) - set(tmap))
        print(f"map OK: {len(tmap)} tables. verify: {sorted(t for t, e in tmap.items() if e['verify'])}")
        print(f"not in the map (stay on the API sync): {left}")
        return 0
    if not a.command and not a.map_report:
        p.error("give a command (full, incremental, reconcile) or --map-report")
    cfg = load_config(a.config)
    if cfg["allowLiveRead"] is not True:
        sys.exit("allowLiveRead is not true in the config: this computer is not cleared to read Firebird.")
    tmap = fb_map.load_map(cfg["mapPath"], catalog)
    src = Source(cfg)
    try:
        if a.map_report:
            names = pick(tmap, a.tables)
            reps = reports_for(src, tmap, names, catalog)
            for tb, r in reps.items():
                print(fb_map.format_report(tb, tmap[tb], r))
            return 0
        marker_scale(cfg)  # after --map-report: that report is what helps the DBA answer this
        return command(a, cfg, catalog, tmap, src, make_storage(cfg))
    except Stop as ex:
        sys.exit(f"STOPPED: {ex}")
    finally:
        src.close()


if __name__ == "__main__":
    sys.exit(main())
