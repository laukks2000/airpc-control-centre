"""The storage, type, lock and merge code firebird_sync.py needs, copied from engine/erp_sync.py so that this folder
stands alone (Python + pip packages + this folder; nothing from engine/).

The files it writes must stay byte-for-byte the layout erp_sync.py writes (erp_raw/<table>.parquet, _staging/<table>/,
RUNNING lock): if you change the logic in erp_sync.py's copy of these functions, change it here too. Differences from
erp_sync.py: AdlsStorage takes its credential from the caller; no ERP client, no Databricks, no `customer` import;
erp_catalog.json is the copy next to this file.
"""

import datetime as dt
import decimal
import hashlib
import io
import json
import os
import socket
import sys
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


class ErpApiError(Exception):
    """Kept under erp_sync's name: raised for a held lock or a lock this run no longer owns."""


def split_keys(fresh_hashes, existing_hashes):
    """(absent, null_hash, different_hash, matching): the listed keys, by what Azure holds for each."""
    absent, null_hash, different_hash, matching = [], [], [], []
    for k, h in fresh_hashes.items():
        if k not in existing_hashes:
            absent.append(k)
        elif not existing_hashes[k]:
            null_hash.append(k)
        elif existing_hashes[k] != h:
            different_hash.append(k)
        else:
            matching.append(k)
    return absent, null_hash, different_hash, matching


def plan_changes(fresh_hashes, existing_hashes, full_refresh, guard_pct, backfill=0):
    """Return (changed_keys, deleted_keys, warning). Keys with no stored hash are left alone, except the
    `backfill` oldest of them."""
    absent, null_hash, different_hash, _ = split_keys(fresh_hashes, existing_hashes)
    changed = (
        list(fresh_hashes)
        if full_refresh
        else absent + different_hash + sorted(null_hash)[: max(0, backfill)]
    )
    deleted = [k for k in existing_hashes if k not in fresh_hashes]
    warning = None
    if deleted and len(fresh_hashes) < len(existing_hashes) * guard_pct / 100.0:
        warning = (
            f"delete skipped: ERP returned {len(fresh_hashes)} records but {len(existing_hashes)} "
            f"are stored (below {guard_pct}% guard). Check the ERP, then re-run with a lower guard."
        )
        deleted = []
    return changed, deleted, warning


class AdlsStorage:
    """Files in an ADLS Gen2 container, signed in with the credential it is given."""

    def __init__(self, account, container, credential):
        from azure.storage.filedatalake import DataLakeServiceClient

        self.where = f"abfss://{container}@{account}.dfs.core.windows.net"
        self.credential = credential  # a certificate on the server, the Azure CLI login on a developer machine
        svc = DataLakeServiceClient(f"https://{account}.dfs.core.windows.net", credential=credential)
        self.fs = svc.get_file_system_client(container)

    def signed_in_as(self):
        import base64

        token = self.credential.get_token("https://storage.azure.com/.default").token
        part = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
        return (
            claims.get("upn")
            or claims.get("unique_name")
            or claims.get("email")
            or claims.get("oid")
        )

    def write(self, path, data):
        # An upload empties the file first, so a Stop halfway would leave 0 bytes: upload beside it, then swap.
        # shortcut: a Stop halfway leaves the .tmp- file (nothing reads it); clean them up if they pile up
        f = self.fs.get_file_client(f"{path}.tmp-{uuid.uuid4().hex[:8]}")
        f.upload_data(data, overwrite=True)
        f.rename_file(f"{self.fs.file_system_name}/{path}")  # replaces the old file in one step

    def read(self, path):
        return self.fs.get_file_client(path).download_file().readall()

    def read_etag(self, path):
        download = self.fs.get_file_client(path).download_file()
        return download.readall(), download.properties.etag

    def create(self, path, data):
        """Write only if nothing is there. False = it exists."""
        from azure.core import MatchConditions

        return self._write_if(path, data, match_condition=MatchConditions.IfMissing)

    def replace(self, path, data, etag):
        """Write only if the file is still the one that had `etag`."""
        from azure.core import MatchConditions

        return self._write_if(path, data, etag=etag, match_condition=MatchConditions.IfNotModified)

    def _write_if(self, path, data, **condition):
        """Upload beside, then rename under a condition Azure checks in the same step (If-None-Match / If-Match)."""
        from azure.core.exceptions import (
            ResourceExistsError,
            ResourceModifiedError,
            ResourceNotFoundError,
        )

        f = self.fs.get_file_client(f"{path}.tmp-{uuid.uuid4().hex[:8]}")
        f.upload_data(data, overwrite=True)
        try:
            f.rename_file(f"{self.fs.file_system_name}/{path}", **condition)
        except (ResourceExistsError, ResourceModifiedError, ResourceNotFoundError):
            f.delete_file()
            return False
        return True

    def exists(self, path):
        return self.fs.get_file_client(path).exists()

    def list(self, prefix):
        from azure.core.exceptions import ResourceNotFoundError

        try:
            return sorted(
                p.name
                for p in self.fs.get_paths(path=prefix, recursive=True)
                if not p.is_directory
            )
        except ResourceNotFoundError:
            return []

    def delete(self, path):
        self.fs.get_file_client(path).delete_file()

    def delete_folder(self, prefix):
        from azure.core.exceptions import ResourceNotFoundError

        try:
            self.fs.get_directory_client(prefix).delete_directory()
        except ResourceNotFoundError:
            pass


class LocalStorage:
    """Same interface on a local folder. Used only by the automated tests."""

    def __init__(self, root):
        self.root, self.where = root, root

    def _p(self, path):
        return os.path.join(self.root, path)

    def write(self, path, data):
        os.makedirs(os.path.dirname(self._p(path)), exist_ok=True)
        tmp = f"{self._p(path)}.tmp-{uuid.uuid4().hex[:8]}"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, self._p(path))

    def read(self, path):
        with open(self._p(path), "rb") as f:
            return f.read()

    def read_etag(self, path):
        data = self.read(path)
        return data, hashlib.sha256(data).hexdigest()

    def create(self, path, data):
        os.makedirs(os.path.dirname(self._p(path)), exist_ok=True)
        try:
            open(self._p(path), "xb").close()  # claims the name; only one caller can
        except FileExistsError:
            return False
        self.write(path, data)
        return True

    def replace(self, path, data, etag):  # not atomic, unlike Azure's: tests only
        if not self.exists(path) or self.read_etag(path)[1] != etag:
            return False
        self.write(path, data)
        return True

    def exists(self, path):
        return os.path.exists(self._p(path))

    def list(self, prefix):
        base = self._p(prefix)
        out = []
        for d, _, files in os.walk(base):
            out += [os.path.relpath(os.path.join(d, f), self.root) for f in files]
        return sorted(out)

    def delete(self, path):
        os.remove(self._p(path))

    def delete_folder(self, prefix):
        import shutil

        shutil.rmtree(self._p(prefix), ignore_errors=True)


def read_parquet(storage, path, columns=None):
    return pq.read_table(io.BytesIO(storage.read(path)), columns=columns)


def write_parquet(storage, path, table):
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="zstd")
    storage.write(path, buf.getvalue())


DECIMAL = pa.decimal128(38, 10)
ARROW_TYPES = {
    "BIGINT": pa.int64(),
    "BOOLEAN": pa.bool_(),
    "DATE": pa.date32(),
    "STRING": pa.string(),
    "TIMESTAMP": pa.timestamp("us", tz="UTC"),
}


def arrow_type(t):
    return DECIMAL if t.startswith("DECIMAL") else ARROW_TYPES[t]


def convert(value, t):
    """ERP value -> Python value of the catalog type. Raises ValueError if it does not fit."""
    if value is None:
        return None
    if t == "STRING":
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (dict, list)):
            return json.dumps(value, default=str)
        return str(value)
    if isinstance(value, str) and value.strip() == "":
        return None
    if t == "BIGINT":
        if isinstance(value, bool):
            raise ValueError
        d = decimal.Decimal(str(value))
        if d != d.to_integral_value():
            raise ValueError
        return int(d)
    if t.startswith("DECIMAL"):
        d = decimal.Decimal(str(value))
        if not d.is_finite():
            raise ValueError
        with decimal.localcontext() as ctx:
            ctx.prec = 38  # the default 28 cannot hold a 19-digit amount at 10 places
            try:
                return d.quantize(decimal.Decimal("1E-10"))
            except decimal.InvalidOperation:
                raise OverflowError from None  # not stored as empty: the table fails
    if t == "BOOLEAN":
        if isinstance(value, bool):
            return value
        s = str(value).strip().lower()
        if s in ("true", "1", "t", "y", "yes"):
            return True
        if s in ("false", "0", "f", "n", "no"):
            return False
        raise ValueError
    if t == "DATE":
        return dt.date.fromisoformat(str(value)[:10])
    if t == "TIMESTAMP":
        return (
            value
            if isinstance(value, dt.datetime)
            else dt.datetime.fromisoformat(str(value))
        )
    raise ValueError(t)


def columns_for(rows, known, meta):
    """Catalog columns + any field the ERP returned that the catalog does not list (STRING) + metadata."""
    names = {c["name"] for c in known} | {c["name"] for c in meta}
    extra = []
    for r in rows:
        for k in r:
            if k not in names:
                names.add(k)
                extra.append({"name": k, "type": "STRING"})
    return known + extra + meta


def to_arrow(rows, columns, warnings, label):
    """rows (list of dicts) -> typed Arrow table. Values that do not fit go NULL (+ warning), except a number
    too large for DECIMAL(38,10), which raises."""
    bad, rounded = {}, {}
    data = {c["name"]: [] for c in columns}
    for r in rows:
        for c in columns:
            raw = r.get(c["name"])
            try:
                v = convert(raw, c["type"])
            except OverflowError:
                raise OverflowError(f"{label}.{c['name']}: a value does not fit {c['type']}") from None
            except (ValueError, decimal.InvalidOperation, TypeError):
                v = None
                bad[c["name"]] = bad.get(c["name"], 0) + 1
            if isinstance(v, decimal.Decimal) and v != decimal.Decimal(str(raw)):
                rounded[c["name"]] = rounded.get(c["name"], 0) + 1
            data[c["name"]].append(v)
    if bad:
        warnings.append(
            f"{label}: values that did not fit their type (stored as empty): {bad}"
        )
    if rounded:
        warnings.append(
            f"{label}: values with more than 10 decimal places (rounded): {rounded}"
        )
    schema = pa.schema([pa.field(c["name"], arrow_type(c["type"])) for c in columns])
    return pa.Table.from_pydict(data, schema=schema)


def align(table, schema):
    """Give `table` every column of `schema` (missing ones as empty), in schema order."""
    cols = []
    for f in schema:
        if f.name in table.column_names:
            col = table[f.name]
            cols.append(col if col.type == f.type else col.cast(f.type))
        else:
            cols.append(pa.nulls(table.num_rows, f.type))
    return pa.Table.from_arrays(cols, schema=schema)


def union_schema(*tables):
    fields, seen = [], set()
    for t in tables:
        if t is None:
            continue
        for f in t.schema:
            if f.name not in seen:
                seen.add(f.name)
                fields.append(f)
    return pa.schema(fields)


def current_path(cfg, table):
    return f"{cfg['base_path']}/{table}.parquet"


def staging_prefix(cfg, endpoint):
    return f"{cfg['base_path']}/_staging/{endpoint}"


def chunk_path(cfg, endpoint, chunk_id, table):
    return f"{staging_prefix(cfg, endpoint)}/{chunk_id}/{table}.parquet"


def staged_chunks(storage, cfg, endpoint):
    """{chunk_id: {table: path}} for chunks saved by this or earlier unfinished runs (oldest first)."""
    out = {}
    prefix = staging_prefix(cfg, endpoint)
    for p in storage.list(prefix):
        rel = p[len(prefix) + 1 :] if p.startswith(prefix + "/") else p
        parts = rel.split("/")
        if len(parts) == 2 and parts[1].endswith(".parquet"):
            out.setdefault(parts[0], {})[parts[1][:-8]] = p
    return dict(sorted(out.items()))


LOCK_MAX_AGE = dt.timedelta(hours=24)
RUN_ID = uuid.uuid4().hex  # one per process: only the run that wrote a lock renews or releases it


def lock_body():
    return json.dumps(
        {"run_id": RUN_ID, "host": socket.gethostname(), "pid": os.getpid(),
         "since": dt.datetime.now(dt.UTC).isoformat()}
    ).encode()


def lock_owner(data):
    try:
        return json.loads(data).get("run_id")
    except (ValueError, AttributeError):
        return None


def take_lock(storage, cfg, endpoint):
    """Refuse to start if another run is working on this table (it would undo this run's chunks)."""
    path = f"{staging_prefix(cfg, endpoint)}/RUNNING"
    if storage.create(path, lock_body()):  # one step: of two runs starting together, one gets False
        return path
    data, etag = storage.read_etag(path)
    try:
        info = json.loads(data)
        age = dt.datetime.now(dt.UTC) - dt.datetime.fromisoformat(info["since"])
        host, since = info["host"], info["since"]
    except (ValueError, KeyError, TypeError):
        raise ErpApiError(
            f"{endpoint}: the lock {path} cannot be read, so it counts as held. Delete it in Azure if no run is going."
        ) from None
    if age < LOCK_MAX_AGE:
        raise ErpApiError(
            f"{endpoint}: another run on {host} (last active {since[:19]} UTC) is "
            f"still working on this table. Wait for it, or if it crashed, delete {path} in Azure."
        )
    print(f"   {endpoint}: replacing a stale lock from {host} ({age} old)", flush=True)
    if not storage.replace(path, lock_body(), etag):  # only if nobody touched it since we read it
        raise ErpApiError(f"{endpoint}: could not replace the stale lock {path}; delete it in Azure and run again.")
    return path


def write_lock(storage, path):
    """Renew our own lock: `since` is the last sign of life, so a run longer than 24 h is not taken for a dead one."""
    if not storage.exists(path) and storage.create(path, lock_body()):
        return
    data, etag = storage.read_etag(path)
    if lock_owner(data) != RUN_ID or not storage.replace(path, lock_body(), etag):
        raise ErpApiError(f"{path}: this run no longer owns the lock, so it stops: one writer per table.")


def release_lock(storage, path):
    if storage.exists(path) and lock_owner(storage.read(path)) == RUN_ID:  # never another run's
        storage.delete(path)


def stored_hashes(storage, cfg, spec, norm):
    """(key -> _row_hash, key -> docdate) from the current file overlaid by staged chunks (latest wins)."""
    key, hashes, dates = spec["key"], {}, {}
    cols = [key, "_row_hash"] + (
        ["docdate"] if any(c["name"] == "docdate" for c in spec["columns"]) else []
    )
    paths = (
        [current_path(cfg, spec["table"])]
        if storage.exists(current_path(cfg, spec["table"]))
        else []
    )
    paths += [
        f[spec["table"]]
        for f in staged_chunks(storage, cfg, spec["table"]).values()
        if spec["table"] in f
    ]
    for p in paths:
        t = read_parquet(storage, p, columns=cols)
        ds = t["docdate"].to_pylist() if "docdate" in cols else [None] * t.num_rows
        for k, h, d in zip(t[key].to_pylist(), t["_row_hash"].to_pylist(), ds):
            if k is not None:
                hashes[norm(k)], dates[norm(k)] = h, d
    return hashes, dates


def save_chunk(
    storage, cfg, spec, endpoint, keys, headers, fresh, detail, key_type, now, warnings
):
    """Write one chunk to Azure: line tables first, header last (a chunk without its header is ignored)."""
    chunk_id = f"{now.strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}"
    meta_child = [
        {"name": "_parent_key", "type": key_type},
        {"name": "_synced_at", "type": "TIMESTAMP"},
    ]
    lines = 0
    for cname, cspec in spec["children"].items():
        rows = []
        for k in keys:
            for line in detail.get(k, {}).get(cname) or []:
                if isinstance(line, dict):
                    rows.append(dict(line, _parent_key=k, _synced_at=now))
        cols = columns_for(rows, cspec["columns"], meta_child)
        write_parquet(
            storage,
            chunk_path(cfg, endpoint, chunk_id, cspec["table"]),
            to_arrow(rows, cols, warnings, cspec["table"]),
        )
        lines += len(rows)
    hrows = [dict(headers[k], _row_hash=fresh[k], _synced_at=now) for k in keys]
    meta = [
        {"name": "_row_hash", "type": "STRING"},
        {"name": "_synced_at", "type": "TIMESTAMP"},
    ]
    cols = columns_for(hrows, spec["columns"], meta)
    write_parquet(
        storage,
        chunk_path(cfg, endpoint, chunk_id, spec["table"]),
        to_arrow(hrows, cols, warnings, spec["table"]),
    )
    return lines


def empty_table(spec_cols, meta):
    return pa.schema(
        [pa.field(c["name"], arrow_type(c["type"])) for c in spec_cols + meta]
    ).empty_table()


def carry_over(new, old, key, cols, tally):
    """`new` plus `cols` copied from the `old` rows with the same `key`; a key not in `old` gets NULL.
    Used for columns this writer never fills (carry, api): a re-written row keeps the value the file already holds."""
    cols = [c for c in cols if old is not None and c in old.column_names]
    if not cols or key not in new.column_names:
        return new
    have = {r[key]: r for r in old.select([key, *cols]).to_pylist()}
    keys = new[key].to_pylist()
    new = new.select([n for n in new.column_names if n not in cols])
    for c in cols:
        new = new.append_column(old.schema.field(c), pa.array([have.get(k, {}).get(c) for k in keys], type=old.schema.field(c).type))
    tally["kept"] += sum(k in have for k in keys)
    return new


def merge(storage, cfg, spec, endpoint, deleted, key_type, keep=None, tally=None):
    """Fold staged chunks (and deletions) into the current files, then remove the chunks.

    keep = {table: [columns]}: columns the staged rows do not carry. For a key that is replaced they keep the value
    the current file holds (lines are matched by dtlkey/autokey); a new key gets NULL. `tally` counts both."""
    key = spec["key"]
    keep = keep or {}
    tally = {} if tally is None else tally
    chunks = staged_chunks(storage, cfg, endpoint)
    head_meta = [
        {"name": "_row_hash", "type": "STRING"},
        {"name": "_synced_at", "type": "TIMESTAMP"},
    ]
    child_meta = [
        {"name": "_parent_key", "type": key_type},
        {"name": "_synced_at", "type": "TIMESTAMP"},
    ]
    if not chunks and not deleted:
        path = current_path(cfg, spec["table"])
        if not storage.exists(
            path
        ):  # first run, nothing found: still create the (empty) files
            write_parquet(storage, path, empty_table(spec["columns"], head_meta))
            for cspec in spec["children"].values():
                write_parquet(
                    storage,
                    current_path(cfg, cspec["table"]),
                    empty_table(cspec["columns"], child_meta),
                )
        return read_parquet(storage, path, columns=[key]).num_rows
    # which chunk holds the final version of each record (only chunks whose header was saved count)
    staged_heads, latest_chunk = [], {}
    for chunk_id, files in chunks.items():
        if spec["table"] not in files:
            continue  # interrupted before its header was saved: ignored, refetched next run
        t = read_parquet(storage, files[spec["table"]])
        staged_heads.append((chunk_id, t))
        for k in t[key].to_pylist():
            latest_chunk[k] = chunk_id
    for k in deleted:  # an older chunk may still hold it
        latest_chunk.pop(k, None)
    replaced = set(latest_chunk) | set(deleted)
    pa_key = arrow_type(key_type)
    replaced_arr = pa.array(sorted(replaced, key=str), type=pa_key)

    # line tables first
    for cname, cspec in spec["children"].items():
        parts, old = [], None
        cur_path = current_path(cfg, cspec["table"])
        lkey = next((k for k in ("dtlkey", "autokey") if any(x["name"] == k for x in cspec["columns"])), None)
        t_tally = tally.setdefault(cspec["table"], {"cols": keep.get(cspec["table"], []), "kept": 0, "rows": 0})
        if storage.exists(cur_path):
            cur = read_parquet(storage, cur_path)
            parts.append(
                cur.filter(
                    pc.invert(pc.is_in(cur["_parent_key"], value_set=replaced_arr))
                )
            )
            if t_tally["cols"] and lkey:
                old = cur.filter(pc.is_in(cur["_parent_key"], value_set=replaced_arr))
        for chunk_id, files in chunks.items():
            if cspec["table"] not in files:
                continue
            t = read_parquet(storage, files[cspec["table"]])
            mine = [k for k, c in latest_chunk.items() if c == chunk_id]
            if mine:
                new = t.filter(pc.is_in(t["_parent_key"], value_set=pa.array(mine, type=pa_key)))
                t_tally["rows"] += new.num_rows
                if t_tally["cols"] and lkey:
                    new = carry_over(new, old, lkey, t_tally["cols"], t_tally)
                parts.append(new)
        schema = union_schema(empty_table(cspec["columns"], child_meta), *parts)
        merged = (
            pa.concat_tables([align(p, schema) for p in parts])
            if parts
            else schema.empty_table()
        )
        sort = [("_parent_key", "ascending")] + (
            [("dtlkey", "ascending")] if "dtlkey" in merged.column_names else []
        )
        write_parquet(storage, cur_path, merged.sort_by(sort))

    # header table last
    parts, old = [], None
    cur_path = current_path(cfg, spec["table"])
    h_tally = tally.setdefault(spec["table"], {"cols": keep.get(spec["table"], []), "kept": 0, "rows": 0})
    if storage.exists(cur_path):
        cur = read_parquet(storage, cur_path)
        parts.append(cur.filter(pc.invert(pc.is_in(cur[key], value_set=replaced_arr))))
        if h_tally["cols"]:
            old = cur.filter(pc.is_in(cur[key], value_set=replaced_arr))
    for chunk_id, t in staged_heads:
        mine = [k for k, c in latest_chunk.items() if c == chunk_id]
        if mine:
            new = t.filter(pc.is_in(t[key], value_set=pa.array(mine, type=pa_key)))
            h_tally["rows"] += new.num_rows
            if h_tally["cols"]:
                new = carry_over(new, old, key, h_tally["cols"], h_tally)
            parts.append(new)
    schema = union_schema(empty_table(spec["columns"], head_meta), *parts)
    merged = (
        pa.concat_tables([align(p, schema) for p in parts])
        if parts
        else schema.empty_table()
    )
    write_parquet(storage, cur_path, merged.sort_by([(key, "ascending")]))
    prefix = staging_prefix(cfg, endpoint)  # the chunk folders only: RUNNING stays until the lock is released
    inside = [p[len(prefix) + 1 :] for p in storage.list(prefix)]
    for folder in sorted({p.split("/")[0] for p in inside if "/" in p}):
        storage.delete_folder(f"{prefix}/{folder}")
    return merged.num_rows


def load_catalog():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "erp_catalog.json")
    if not os.path.exists(path):
        sys.exit(f"erp_catalog.json not found next to erp_core.py ({path}).")
    with open(path) as f:
        return json.load(f)
