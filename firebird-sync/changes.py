"""Append-only change files, manifests, and compaction for erp_raw. Nothing here touches Firebird.

Layout, under <erpRawPath>/_changes/:
  <table>/<run_id>.parquet        rows one run found changed (headers: the written columns + _row_hash, _synced_at,
                                  _run_id, _op; lines: the written columns + _parent_key, _synced_at, _run_id, _op)
  <table>/<run_id>.api.parquet    only the "api" columns of those rows (written by api_topup.py)
  _manifests/<seq>-<run_id>.json  one per run: the files it wrote, with rows, bytes and sha256. A file no manifest lists
                                  is an orphan (the run died before its manifest) and nothing applies it
  _manifests/COMMIT               short lock: sequence numbers are handed out one at a time
  _applied.json                   written by Databricks (apply_changes): the last manifest it applied
Order of a run: data files, then the manifest, then each table's cutoff in _state/ (If-Match).
A file in the manifest is never rewritten: files are created only if absent.
"""

import contextlib
import datetime as dt
import hashlib
import io
import json
import time
import uuid

import erp_core as ec
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

VERSION = 1
COMMIT_STALE = dt.timedelta(minutes=10)
META_DROP = ("_op", "_run_id")  # in change files only, never in the base files


class CommitBusy(Exception):
    pass


def root(ecfg):
    return f"{ecfg['base_path']}/_changes"


def new_run_id(now=None):
    return f"{(now or dt.datetime.now(dt.UTC)):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"


def data_path(ecfg, table, run_id, api=False):
    return f"{root(ecfg)}/{table}/{run_id}{'.api' if api else ''}.parquet"


def seq_of(name):
    return int(name.rsplit("/", 1)[-1].split("-", 1)[0])


def write_data(storage, ecfg, table, run_id, arrow, api=False):
    """Create the change file (never overwrite) and return its manifest entry (without kind and cutoff)."""
    path = data_path(ecfg, table, run_id, api)
    buf = io.BytesIO()
    pq.write_table(arrow, buf, compression="zstd")
    data = buf.getvalue()
    if not storage.create(path, data):
        raise FileExistsError(f"{path} already exists: a change file is written once")
    return {"table": table, "path": path, "rows": arrow.num_rows, "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest()}


# ---------------------------------------------------------------- manifests


def manifest_names(storage, ecfg):
    """The committed manifests, oldest first (by sequence number)."""
    prefix = f"{root(ecfg)}/_manifests/"
    names = [p.rsplit("/", 1)[-1] for p in storage.list(prefix.rstrip("/")) if p.endswith(".json")]
    return sorted(names, key=seq_of)


def read_manifest(storage, ecfg, name):
    return json.loads(storage.read(f"{root(ecfg)}/_manifests/{name}"))


def read_applied(storage, ecfg):
    p = f"{root(ecfg)}/_applied.json"
    return json.loads(storage.read(p)) if storage.exists(p) else None


class _Commit:
    """Only one run at a time numbers a manifest. A lock older than COMMIT_STALE belongs to a dead run."""

    def __init__(self, storage, ecfg, wait=30, sleep=time.sleep):
        self.st, self.path, self.wait, self.sleep = storage, f"{root(ecfg)}/_manifests/COMMIT", wait, sleep

    def body(self):
        return json.dumps({"run_id": ec.RUN_ID, "since": dt.datetime.now(dt.UTC).isoformat()}).encode()

    def __enter__(self):
        for _ in range(self.wait + 1):
            if self.st.create(self.path, self.body()):
                return self
            data, etag = self.st.read_etag(self.path)
            try:
                age = dt.datetime.now(dt.UTC) - dt.datetime.fromisoformat(json.loads(data)["since"])
            except (ValueError, KeyError, TypeError):
                age = dt.timedelta(0)  # unreadable: counts as held
            if age > COMMIT_STALE and self.st.replace(self.path, self.body(), etag):
                return self
            self.sleep(1)
        raise CommitBusy(f"{self.path} is held by another run; no manifest was written")

    def __exit__(self, *exc):
        with contextlib.suppress(Exception):  # a lock we cannot read again is left to go stale
            if json.loads(self.st.read(self.path)).get("run_id") == ec.RUN_ID:
                self.st.delete(self.path)


def commit(storage, ecfg, run_id, files, meta, wait=30, sleep=time.sleep):
    """Write the run's manifest (create-if-absent) with the next sequence number. Returns its name."""
    with _Commit(storage, ecfg, wait, sleep):
        names = manifest_names(storage, ecfg)
        seq = seq_of(names[-1]) + 1 if names else 1
        name = f"{seq:010d}-{run_id}.json"
        doc = {"version": VERSION, "name": name, "seq": seq, "run_id": run_id, "prior": names[-1] if names else None,
               "at": dt.datetime.now(dt.UTC).isoformat(), **meta, "files": files}
        if not storage.create(f"{root(ecfg)}/_manifests/{name}", json.dumps(doc, sort_keys=True).encode()):
            raise FileExistsError(f"manifest {name} exists: a manifest is written once")
    return name


# ---------------------------------------------------------------- what a table holds now (base + committed changes)


def effective_hashes(storage, ecfg, spec, norm, after=None):
    """{key: _row_hash} of a header table as the committed change files leave it: the base file, then every manifest
    after `after` in order (upserts set, deletes remove). Orphan files are not in a manifest, so they are never read."""
    hashes, _ = ec.stored_hashes(storage, ecfg, spec, norm)
    key, head = spec["key"], spec["table"]
    for name in manifest_names(storage, ecfg):
        if after and seq_of(name) <= seq_of(after):
            continue
        for f in read_manifest(storage, ecfg, name)["files"]:
            if f["table"] == head and f["kind"] == "header":
                t = ec.read_parquet(storage, f["path"], columns=[key, "_row_hash", "_op"])
                for k, h, op in zip(t[key].to_pylist(), t["_row_hash"].to_pylist(), t["_op"].to_pylist(), strict=True):
                    if op == "delete":
                        hashes.pop(norm(k), None)
                    else:
                        hashes[norm(k)] = h
    return hashes


# ---------------------------------------------------------------- compaction


def _cols(r, key):
    return {c: v for c, v in r.items() if c != key and not c.startswith("_")}


def _strip(r):
    return {k: v for k, v in r.items() if k not in META_DROP}


def _schema(cur, seen):
    """The base file's columns, then any column a change file adds; the change-only meta columns never go in a base file."""
    return pa.schema([f for f in ec.union_schema(cur, *seen) if f.name not in META_DROP])


def _ids(table, col, keys):
    return pa.array(sorted(keys, key=str), type=table.schema.field(col).type)


def _swap(cur, col, replaced, new_rows, schema):
    """`cur` without the rows whose `col` is in `replaced`, plus `new_rows` (dicts), all in `schema`."""
    parts = []
    if cur is not None:
        keep = cur.filter(pc.invert(pc.is_in(cur[col], value_set=_ids(cur, col, replaced)))) if replaced else cur
        parts.append(ec.align(keep, schema))
    if new_rows:
        parts.append(pa.Table.from_pylist(new_rows, schema=schema))
    return pa.concat_tables(parts) if parts else schema.empty_table()


def _patch(table, col, updates):
    """`table` with the columns in updates[k] set on the rows whose `col` is k (columns the table lacks are ignored)."""
    if not updates:
        return table
    hit = pc.is_in(table[col], value_set=_ids(table, col, updates))
    rows = table.filter(hit).to_pylist()
    for r in rows:
        r.update({c: v for c, v in updates[r[col]].items() if c in table.column_names})
    rest = table.filter(pc.invert(hit))
    return pa.concat_tables([rest, pa.Table.from_pylist(rows, schema=table.schema)]) if rows else rest


def fold(storage, ecfg, spec, manifests, norm):
    """Fold the committed change files of one endpoint into its base files, in manifest order: the latest version of a
    header wins, its lines are replaced as a set, deletes are removed. A column a change file does not write (carry, api)
    keeps the base file's value, for headers and, by dtlkey/autokey, for lines. A base row stamped later than a change
    (a later full load) is not overwritten. Returns ({table: arrow to write}, changed keys)."""
    key, head = spec["key"], spec["table"]
    kids = {c["table"]: c for c in spec["children"].values()}
    kk = {t: next((k for k in ("dtlkey", "autokey") if any(x["name"] == k for x in c["columns"])), None) for t, c in kids.items()}
    latest, lines, api_h, api_l = {}, {t: {} for t in kids}, {}, {t: {} for t in kids}
    seen = {t: [] for t in (head, *kids)}
    order = {"header": 0, "line": 1, "api_header": 2, "api_line": 2}  # a manifest's headers before its lines
    for m in manifests:
        for f in sorted((f for f in m["files"] if f["table"] in seen), key=lambda f: order[f["kind"]]):
            t = ec.read_parquet(storage, f["path"])
            seen[f["table"]].append(t)
            for r in t.to_pylist():
                if f["kind"] == "header":
                    latest[norm(r[key])] = r
                    for ln in lines.values():  # a newer version replaces the lines, even with none
                        ln[norm(r[key])] = []
                elif f["kind"] == "line":
                    lines[f["table"]].setdefault(norm(r["_parent_key"]), []).append(r)
                elif f["kind"] == "api_header":
                    api_h.setdefault(norm(r[key]), {}).update(_cols(r, key))
                else:
                    api_l[f["table"]].setdefault(r[kk[f["table"]]], {}).update(_cols(r, kk[f["table"]]))
    cur = {t: (ec.read_parquet(storage, ec.current_path(ecfg, t)) if storage.exists(ec.current_path(ecfg, t)) else None) for t in seen}
    head_t, old = cur[head], {}
    if head_t is not None and (latest or api_h):
        sel = head_t.filter(pc.is_in(head_t[key], value_set=_ids(head_t, key, {*latest, *api_h})))
        old = {norm(r[key]): r for r in sel.to_pylist()}

    def stale(k, r):
        o = old.get(k)
        return bool(o and o.get("_synced_at") and r["_synced_at"] and o["_synced_at"] > r["_synced_at"])

    newer = {k: r for k, r in latest.items() if not stale(k, r)}
    put = {k: r for k, r in newer.items() if r["_op"] != "delete"}
    out, sch, rows = {}, _schema(head_t, seen[head]), []
    for k, r in put.items():
        row = {c: old.get(k, {}).get(c) for c in sch.names}  # carry and api columns: the base row's
        row.update(_strip(r))
        row.update(api_h.get(k, {}))
        rows.append(row)
    merged = _swap(head_t, key, set(newer), rows, sch)
    out[head] = _patch(merged, key, {k: v for k, v in api_h.items() if k not in newer}).sort_by([(key, "ascending")])
    for t in kids:
        lt, k2 = cur[t], kk[t]
        s, old_l, rows = _schema(lt, seen[t]), {}, []
        if lt is not None and k2 and newer:
            sel = lt.filter(pc.is_in(lt["_parent_key"], value_set=_ids(lt, "_parent_key", newer)))
            old_l = {r[k2]: r for r in sel.to_pylist()}
        for k in put:
            for r in lines[t].get(k, []):
                row = {c: old_l.get(r.get(k2), {}).get(c) for c in s.names}
                row.update(_strip(r))
                row.update(api_l[t].get(r.get(k2), {}))
                rows.append(row)
        if lt is None and not rows:
            continue
        merged = _swap(lt, "_parent_key", set(newer), rows, s)
        if k2:
            merged = _patch(merged, k2, api_l[t])
        out[t] = merged.sort_by([("_parent_key", "ascending")] + ([(k2, "ascending")] if k2 else []))
    return out, set(newer) | set(api_h)
