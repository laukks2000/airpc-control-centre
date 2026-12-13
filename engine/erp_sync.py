"""SQL Account ERP -> Parquet files on Azure Data Lake Storage Gen2 (runs on your Mac).

Reads from the ERP only (HTTP GET); never writes to it.

For each ERP table in SETTINGS["modules"]:
  1. Lists the records (documents: one day at a time; others: 50 per page).
  2. Fingerprints each record (_row_hash) and compares with what is already in Azure,
     so unchanged records are skipped and nothing is duplicated.
  3. Fetches line items for new/changed records, in chunks of SETTINGS["chunk_size"].
  4. Saves every chunk straight to Azure (<base>/_staging/...): nothing is written to this Mac's disk.
     A stopped run resumes from the last saved chunk.
  5. At the end, merges the chunks into one current file per table, e.g.
        <base>/salesorder.parquet
        <base>/salesorder_sdsdocdetail.parquet
     and removes the chunk files.

Extra columns added by this script (all start with "_"):
  headers: _row_hash, _synced_at      line tables: _parent_key, _synced_at
Everything else is exactly what the ERP returns.

Run:   caffeinate -i uv run python engine/erp_sync.py --customer ninamaju
Needs: erp_catalog.json next to this file; `az login` done; ERP keys in macOS Keychain.
"""

# ============================================================================ SETTINGS
# Edit these, save, then run. Values specific to a customer (storage, ERP API) are not here:
# they come from customers/<name>/customer.json.
SETTINGS = {
    "mode": "sync",  # check = test ERP + Azure access, writes only a tiny test file | sync = copy data
    "modules": "ALL",  # ERP tables: one name, a comma list, or ALL
    "date_from": "yesterday",  # period start (YYYY-MM-DD, today or yesterday). Blank = full history
    "date_to": "today",  # period end (blank = same as date_from)
    "max_workers": 1,  # ERP connections used at once (ERP allows 26 in total, shared with staff)
    "chunk_size": 500,  # save to Azure every N records
    "pause_seconds": 2,  # wait before each ERP request
    "limit_wait_minutes": 0,  # on "maximum 26 connections": 0 = stop at once; e.g. 3 = wait 3 min, retry (3x)
    "push_databricks": True,  # True = after saving to Azure, also merge those tables into Databricks (databricks_load.py's settings apply). False = Azure only
    "full_refresh": False,  # True = re-fetch everything in the period even if unchanged
    "backfill_null_hash": 0,  # records stored without a _row_hash (Firebird import) are NOT fetched by a normal run.
    # N = fetch at most N of them per table in this run, oldest key first (off-peak runs). 0 = off
    "recheck_days": 1,  # also re-fetch lines of orders dated in the last N days, even if their header
    # looks unchanged (catches line-only edits). Costs 1 ERP call per order: ~275/day. A period that reaches
    # those days is widened to start N days ago
    "history_start": "auto",  # first date for a full-history load (YYYY-MM-DD or auto)
    "delete_guard_pct": 90,  # skip deletes if the ERP returns < this % of the stored records in the scanned dates
}
# ============================================================================

import argparse
import collections
import datetime as dt
import decimal
import hashlib
import hmac
import io
import json
import os
import random
import re
import socket
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import quote, unquote, urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

import customer

SETTINGS.update(customer.sync_settings())  # default customer; --customer replaces these

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
)
RETRY_STATUS = {429, 500, 502, 503, 504}
MAX_PAGES = 100_000

# ---------------------------------------------------------------- API client


class ErpApiError(Exception):
    pass


class ErpConnectionLimit(ErpApiError):
    """The ERP is overloaded (connection limit reached or out of memory): stop the whole run, never retry into it."""


def _hmac(key, msg):
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def sigv4_headers(
    method, host, path, query, access_key, secret_key, region, service, now=None
):
    """AWS Signature Version 4 headers (same scheme as Postman's 'AWS Signature' auth).

    `path` and `query` must be exactly what is sent on the wire (already URL-encoded).
    """
    now = now or dt.datetime.now(dt.UTC)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    datestamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(b"").hexdigest()  # GET only: empty body
    # the ERP checks a "/" inside a key as a plain "/", though it must be sent as %2F (probed live 2026-12-13)
    canonical_uri = quote((path or "/").replace("%2F", "/"), safe="/~")
    headers = {"host": host, "x-amz-date": amz_date}
    signed = ";".join(sorted(headers))
    canonical_headers = "".join(f"{k}:{headers[k].strip()}\n" for k in sorted(headers))
    canonical_request = "\n".join(
        [method, canonical_uri, query, canonical_headers, signed, payload_hash]
    )
    scope = f"{datestamp}/{region}/{service}/aws4_request"
    to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    k = _hmac(("AWS4" + secret_key).encode("utf-8"), datestamp)
    k = _hmac(_hmac(_hmac(k, region), service), "aws4_request")
    signature = hmac.new(k, to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    out = {
        "X-Amz-Date": amz_date,
        "Authorization": f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed}, Signature={signature}",
    }
    return out


def encode_query(params):
    """Canonical (sorted, RFC3986-encoded) query string; also used as the wire query."""
    if not params:
        return ""
    items = sorted((str(k), "" if v is None else str(v)) for k, v in params.items())
    return "&".join(
        f"{quote(k, safe='-_.~')}={quote(v, safe='-_.~')}" for k, v in items
    )


class ErpClient:
    def __init__(
        self,
        host,
        access_key,
        secret_key,
        region,
        service,
        timeout=90,
        max_tries=6,
        pause=0.0,
        limit_wait_min=0,
        limit_retries=3,
    ):
        self.base = host.rstrip("/")
        self.netloc = urlsplit(self.base).netloc
        self.creds = (access_key, secret_key, region, service)
        self.timeout, self.max_tries = timeout, max_tries
        self.pause, self.limit_wait_min, self.limit_retries = (
            pause,
            limit_wait_min,
            limit_retries,
        )
        self.http = requests.Session()
        # "Connection: close" = every request opens and closes its own connection; nothing is kept open between calls
        self.http.headers.update(
            {
                "User-Agent": USER_AGENT,
                "Accept": "application/json",
                "Connection": "close",
            }
        )

    def close(self):
        self.http.close()

    def get(self, path, params=None):
        """GET only (this script never writes to the ERP). `path` must already be URL-encoded."""
        method = "GET"
        query = encode_query(params)
        url = self.base + path + (f"?{query}" if query else "")
        limit_hits = 0
        attempt = 0
        while attempt < self.max_tries:
            attempt += 1
            if self.pause:
                time.sleep(
                    self.pause
                )  # be gentle with the ERP: each request uses one of its 26 connections
            headers = sigv4_headers(method, self.netloc, path, query, *self.creds)
            try:
                r = self.http.get(url, headers=headers, timeout=self.timeout)
            except requests.RequestException as e:
                err = f"{type(e).__name__}: {e}"
                r = None
            if r is not None and r.status_code < 400:
                try:
                    return r.json() if r.content else None
                except ValueError as e:  # HTTP 200 with a proxy/maintenance page: retry like a dropped connection
                    err, r = f"not JSON: {e}", None
            # Server-side connection limit (shared with staff logins): retrying only makes it worse. Stop now.
            if r is not None and "concurrent database connections" in r.text:
                if self.limit_wait_min and limit_hits < self.limit_retries:
                    limit_hits += 1
                    attempt -= 1
                    print(
                        f"   (ERP connection limit reached; waiting {self.limit_wait_min} min for idle sessions "
                        f"to close, {limit_hits}/{self.limit_retries})",
                        flush=True,
                    )
                    time.sleep(self.limit_wait_min * 60)
                    continue
                raise ErpConnectionLimit(
                    "SQL Account connection limit reached (shared with staff logins). Stopped at once "
                    "so staff are not locked out. Ask the ERP admin to clear idle sessions, then run "
                    "again with a low max_workers. Server said: " + r.text[:300]
                )
            # The ERP server itself is struggling: more requests make it worse for staff. Stop now.
            if (
                r is not None
                and r.status_code >= 500
                and (
                    "allocate memory" in r.text.lower()
                    or "out of memory" in r.text.lower()
                )
            ):
                raise ErpConnectionLimit(
                    "SQL Account reported it is out of memory. Stopped at once so the ERP can "
                    "recover. Run again later. Server said: " + r.text[:300]
                )
            # SQL Account answers an empty page / missing record with HTTP 400 "No record found."
            if r is not None and r.status_code == 400 and "No record found" in r.text:
                return {"data": []}
            if r is not None and r.status_code == 401:  # diagnostic only: do odd characters in the key break signing?
                parts = path.split("/", 2)
                k = unquote(parts[2]) if len(parts) > 2 else ""
                print(
                    f"   (HTTP 401 on /{parts[1]}: the key has space={' ' in k}, plus={'+' in k}, "
                    f"slash={'/' in k}, non-ascii={not k.isascii()})",
                    flush=True,
                )
            if r is not None and r.status_code not in RETRY_STATUS:
                raise ErpApiError(
                    f"{method} {path} -> HTTP {r.status_code}: {r.text[:500]}"
                )
            if attempt == self.max_tries:
                detail = (
                    f"HTTP {r.status_code}: {r.text[:300]}" if r is not None else err
                )
                raise ErpApiError(
                    f"{method} {path} failed after {attempt} tries -> {detail}"
                )
            wait = min(60, 2**attempt) + random.random()
            if r is not None and r.headers.get("Retry-After", "").isdigit():
                wait = max(wait, int(r.headers["Retry-After"]))
            why = f"HTTP {r.status_code}" if r is not None else err[:120]
            print(
                f"   (ERP not answering: {method} {path}{'?' + query if query else ''} -> {why}; "
                f"retry {attempt}/{self.max_tries - 1} in {wait:.0f}s)",
                flush=True,
            )
            time.sleep(wait)


def records_of(payload):
    """The API wraps results as {"pagination":..., "data":[...]}; tolerate a bare list/object too."""
    if payload is None:
        return []
    if isinstance(payload, dict) and "data" in payload:
        payload = payload["data"]
    if isinstance(payload, dict):
        return [payload]
    return list(payload or [])


def fetch_all(client, path, workers=1, label=None):
    """Page through a list endpoint with offset until a short/empty page.

    The first page tells us the server's page size (SQL Account: fixed 50); after that, `workers`
    pages are requested at once. HTTP 400 "No record found." is treated as an empty page.
    """

    def page(offset):
        payload = client.get(path, {"offset": offset})
        rows = records_of(payload)
        pag = payload.get("pagination", {}) if isinstance(payload, dict) else {}
        return rows, pag

    rows, pag = page(0)
    out = list(rows)
    limit = int(pag.get("limit") or len(rows) or 1)
    if len(rows) < limit:
        return out
    offset, t0, pages = limit, time.time(), 1
    pool, wait = ThreadPoolExecutor(max_workers=max(1, workers)), True
    try:
        while pages < MAX_PAGES:
            offsets = [offset + i * limit for i in range(max(1, workers))]
            results = list(pool.map(page, offsets))  # keeps offset order
            done = False
            for rws, _ in results:
                out.extend(rws)
                pages += 1
                if len(rws) < limit:
                    done = True
                    break
            if done:
                return out
            offset = offsets[-1] + limit
            if label and pages % 200 < max(1, workers):
                print(
                    f"   {label}: listed {len(out):,} records ({len(out) / max(time.time() - t0, 1):.0f}/s)",
                    flush=True,
                )
    except KeyboardInterrupt:  # Stop: do not wait for requests in flight, the table's lock must be released now
        wait = False
        raise
    finally:
        pool.shutdown(wait=wait, cancel_futures=True)
    raise ErpApiError(f"{path}: more than {MAX_PAGES} pages, stopping")


def fetch_by_day(client, endpoint, start, end, workers=1, label=None):
    """List a document table one docdate at a time (small offsets only), like the Outstanding-SO collection.

    Deep offsets make the SQL Account server slow down and eventually fail with HTTP 500, so this avoids them.
    """
    days = [start + dt.timedelta(days=d) for d in range((end - start).days + 1)]

    def one_day(day):
        ds, out, offset = day.isoformat(), [], 0
        while True:
            payload = client.get(f"/{endpoint}", {"docdate": ds, "offset": offset})
            rows = records_of(payload)
            wrong = [r for r in rows if str(r.get("docdate"))[:10] != ds]
            if wrong:
                raise ErpApiError(
                    f"/{endpoint}: docdate filter not applied (asked {ds}, got {wrong[0].get('docdate')})"
                )
            out.extend(rows)
            pag = payload.get("pagination", {}) if isinstance(payload, dict) else {}
            if len(rows) < int(pag.get("limit") or 50):
                return out
            offset += len(rows)

    out, t0 = [], time.time()
    pool = ThreadPoolExecutor(max_workers=max(1, workers))
    try:
        for i, rows in enumerate(pool.map(one_day, days), 1):
            out.extend(rows)
            every = 7 if len(days) <= 120 else 365
            if label and (i % every == 0 or i == len(days)):
                print(
                    f"   {label}: listed up to {days[i - 1]} ({i:,}/{len(days):,} days, {len(out):,} records, "
                    f"{_fmt_secs(time.time() - t0)})",
                    flush=True,
                )
    except BaseException:
        pool.shutdown(
            wait=False, cancel_futures=True
        )  # stop queued calls at once on error or Interrupt
        raise
    pool.shutdown()
    return out


def parse_day(value):
    """'' -> None; 'today' / 'yesterday' / 'YYYY-MM-DD' -> date (Malaysia time, UTC+8)."""
    v = (value or "").strip().lower()
    if v in ("", "all"):
        return None
    today = (dt.datetime.now(dt.UTC) + dt.timedelta(hours=8)).date()
    if v == "today":
        return today
    if v == "yesterday":
        return today - dt.timedelta(days=1)
    return dt.date.fromisoformat(v)


def history_start(client, endpoint, setting):
    """First day to scan: the widget value, or (auto) 1 January of the year before the oldest record on page 1."""
    if setting and setting.lower() != "auto":
        return dt.date.fromisoformat(setting)
    rows = records_of(client.get(f"/{endpoint}", {"offset": 0}))
    dates = []
    for r in rows:
        try:
            dates.append(dt.date.fromisoformat(str(r.get("docdate"))[:10]))
        except ValueError:
            pass
    first = min(dates) if dates else dt.date(2000, 1, 1)
    return dt.date(first.year - 1, 1, 1)


def _fmt_secs(sec):
    sec = int(sec)
    return (
        f"{sec // 3600}h{sec % 3600 // 60:02d}m"
        if sec >= 3600
        else f"{sec // 60}m{sec % 60:02d}s"
    )


def key_path(endpoint, key_value):
    return f"/{endpoint}/{quote(str(key_value), safe='')}"


# ---------------------------------------------------------------- record helpers


def row_hash(record, child_names):
    clean = {k: v for k, v in record.items() if k not in child_names}
    return hashlib.sha256(
        json.dumps(clean, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()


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


# ============================================================================ Azure storage


class AdlsStorage:
    """Files in an ADLS Gen2 container, signed in with your Azure login (az login)."""

    def __init__(self, account, container):
        from azure.identity import AzureCliCredential
        from azure.storage.filedatalake import DataLakeServiceClient

        self.where = f"abfss://{container}@{account}.dfs.core.windows.net"
        self.credential = (
            AzureCliCredential()
        )  # exactly the account you signed in with: az login
        svc = DataLakeServiceClient(
            f"https://{account}.dfs.core.windows.net", credential=self.credential
        )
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


# ============================================================================ types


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


# ============================================================================ paths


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


# ============================================================================ one ERP table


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


def take_locks(storage, cfg, endpoints):
    """Lock several tables, or none: if one is busy, the ones already taken are released and the error is raised."""
    taken = []
    try:
        for e in endpoints:
            taken.append(take_lock(storage, cfg, e))
    except BaseException:
        for p in taken:
            release_lock(storage, p)
        raise
    return taken


def release_lock(storage, path):
    if storage.exists(path) and lock_owner(storage.read(path)) == RUN_ID:  # never another run's
        storage.delete(path)


def clear_locks(storage, cfg, pid):
    """Remove the RUNNING files that process `pid` on this computer left behind; saved chunks stay.
    Only call once that process has exited. Returns the paths removed."""
    removed = []
    for path in storage.list(f"{cfg['base_path']}/_staging"):
        if not path.endswith("/RUNNING"):
            continue
        try:
            info = json.loads(storage.read(path))
        except ValueError:  # cannot tell whose it is: leave it
            continue
        if (info.get("host"), info.get("pid")) == (socket.gethostname(), pid):
            storage.delete(path)
            removed.append(path)
    return removed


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


def merge(storage, cfg, spec, endpoint, deleted, key_type):
    """Fold staged chunks (and deletions) into the current files, then remove the chunks."""
    key = spec["key"]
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
        parts = []
        cur_path = current_path(cfg, cspec["table"])
        if storage.exists(cur_path):
            cur = read_parquet(storage, cur_path)
            parts.append(
                cur.filter(
                    pc.invert(pc.is_in(cur["_parent_key"], value_set=replaced_arr))
                )
            )
        for chunk_id, files in chunks.items():
            if cspec["table"] not in files:
                continue
            t = read_parquet(storage, files[cspec["table"]])
            mine = [k for k, c in latest_chunk.items() if c == chunk_id]
            if mine:
                parts.append(
                    t.filter(
                        pc.is_in(
                            t["_parent_key"], value_set=pa.array(mine, type=pa_key)
                        )
                    )
                )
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
    parts = []
    cur_path = current_path(cfg, spec["table"])
    if storage.exists(cur_path):
        cur = read_parquet(storage, cur_path)
        parts.append(cur.filter(pc.invert(pc.is_in(cur[key], value_set=replaced_arr))))
    for chunk_id, t in staged_heads:
        mine = [k for k, c in latest_chunk.items() if c == chunk_id]
        if mine:
            parts.append(
                t.filter(pc.is_in(t[key], value_set=pa.array(mine, type=pa_key)))
            )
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


# handover p.24: published from different points in time, these three overstate outstanding orders
PUBLISH_TOGETHER = ("salesorder", "deliveryorder", "salesinvoice")


def publishable(ok):
    """(tables to push, tables held back) from the tables that succeeded: the sales three go together or not at all."""
    if all(m in ok for m in PUBLISH_TOGETHER):
        return ok, []
    return [m for m in ok if m not in PUBLISH_TOGETHER], [m for m in ok if m in PUBLISH_TOGETHER]


def held_message(held):
    return (f"WARNING: not pushed to Databricks: {held}. {', '.join(PUBLISH_TOGETHER)} are pushed only when all "
            f"three succeed in the same run.")


def push_tables(catalog, modules):
    """File names of the modules' header and line tables, as databricks_load.py's `only` setting wants them."""
    return ",".join(t for m in modules for t in [catalog[m]["table"], *(c["table"] for c in catalog[m]["children"].values())])


def push_databricks(cfg, storage, catalog, modules):
    """Last step: merge the files just written into the Databricks tables. Same code as databricks_load.py, so
    deletes keep its guard. The Azure files stay the source of truth: this never reads the API rows directly."""
    import databricks_load as dl

    dcfg = {**dl.SETTINGS, **{k: cfg[k] for k in ("catalog", "schema", "host") if k in cfg},
            "source": f"{storage.where}/{cfg['base_path']}", "only": push_tables(catalog, modules)}
    print("\nPushing to Databricks ...", flush=True)
    dl.main(dcfg)


def retry_path(cfg, endpoint):
    return f"{cfg['base_path']}/_retry/{endpoint}.json"


def read_retry(storage, cfg, endpoint):
    """Keys that failed in earlier runs and are not saved yet."""
    path = retry_path(cfg, endpoint)
    return json.loads(storage.read(path)) if storage.exists(path) else []


def write_retry(storage, cfg, endpoint, keys):
    path = retry_path(cfg, endpoint)
    if keys:
        storage.write(path, json.dumps(sorted(keys)).encode())
    elif storage.exists(path):
        storage.delete(path)


def fail_causes(failed):
    """'12 x HTTP 401, 3 x empty or missing detail response' from (key, message) pairs."""
    causes = collections.Counter(
        m[0] if (m := re.search(r"HTTP \d{3}", msg)) else msg.split(" -> ")[-1][:60] for _, msg in failed
    )
    return ", ".join(f"{n:,} x {cause}" for cause, n in causes.most_common())


def sync_module(client, storage, catalog, endpoint, cfg):
    lock = take_lock(storage, cfg, endpoint)
    try:
        return _sync_module(client, storage, catalog, endpoint, cfg)
    finally:
        release_lock(storage, lock)


def _sync_module(client, storage, catalog, endpoint, cfg):
    spec = catalog[endpoint]
    key, children = spec["key"], spec["children"]
    child_names = set(children)
    key_type = next((c["type"] for c in spec["columns"] if c["name"] == key), "STRING")
    norm = str if key_type == "STRING" else int
    stats = {"fetched": 0, "changed": 0, "deleted": 0, "child_rows": 0, "warnings": []}
    t_start = time.time()

    # 1. list the records
    has_date = any(c["name"] == "docdate" for c in spec["columns"])
    d_from, d_to = parse_day(cfg["date_from"]), parse_day(cfg["date_to"])
    window = bool(has_date and (d_from or d_to))
    if window:
        start, end = d_from or d_to, d_to or d_from
        recheck = int(cfg.get("recheck_days") or 0)
        since = parse_day("today") - dt.timedelta(days=recheck)
        if recheck and end >= since and start > since:  # the recent days must be listed too, or there is nothing to re-check
            print(f"   {endpoint}: period widened to start {since}: the last {recheck} days are re-checked", flush=True)
            start = since
        elif recheck and end < since:
            print(f"   {endpoint}: re-check skipped: the period ends before the last {recheck} days", flush=True)
        print(
            f"   {endpoint}: PERIOD {start} to {end} only (nothing outside it is read, changed or deleted)",
            flush=True,
        )
        records = fetch_by_day(
            client, endpoint, start, end, cfg["max_workers"], label=endpoint
        )
    elif has_date:
        start = history_start(client, endpoint, cfg["history_start"])
        end = parse_day("today") + dt.timedelta(days=60)
        print(f"   {endpoint}: listing day by day from {start} to {end}", flush=True)
        records = fetch_by_day(
            client, endpoint, start, end, cfg["max_workers"], label=endpoint
        )
    else:
        records = fetch_all(client, f"/{endpoint}", cfg["max_workers"], label=endpoint)
    stats["fetched"] = len(records)
    t_listed = time.time()
    print(
        f"   {endpoint}: listed {len(records):,} records in {_fmt_secs(time.time() - t_start)}",
        flush=True,
    )
    headers, inline, no_key = {}, {}, 0

    def complete(r):  # the list's own lines are used only when every child array is there
        return bool(child_names) and all(isinstance(r.get(c), list) for c in child_names)

    for r in records:
        k = r.get(key)
        if k is None or k == "":
            no_key += 1
            continue
        k = norm(k)
        headers[k] = {c: v for c, v in r.items() if c not in child_names}
        if complete(r):
            inline[k] = r
    if no_key:
        stats["warnings"].append(f"{no_key} records had no '{key}' and were skipped")

    # 2. compare with what is already in Azure
    fresh = {k: row_hash(h, child_names) for k, h in headers.items()}
    existing, stored_dates = stored_hashes(storage, cfg, spec, norm)
    if has_date:  # period or full history: only records dated inside the scanned range can count as deleted
        existing = {
            k: h
            for k, h in existing.items()
            if k in fresh
            or (stored_dates.get(k) is not None and start <= stored_dates[k] <= end)
        }
    absent, null_hash, different_hash, matching = split_keys(fresh, existing)
    changed, deleted, warn = plan_changes(
        fresh, existing, cfg["full_refresh"], cfg["delete_guard_pct"], int(cfg.get("backfill_null_hash") or 0)
    )
    backfilled = 0 if cfg["full_refresh"] else len(set(changed) & set(null_hash))
    forced = len(null_hash) + len(matching) if cfg["full_refresh"] else 0
    if warn:
        stats["warnings"].append(warn)
    # A record added or removed while listing shifts the pages, so a live one can be missed. Ask for each by its key.
    # shortcut: one lookup at a time; use the pool if a run ever has thousands of deletes
    gone, unsure = [], []
    for k in deleted:
        try:
            got = records_of(client.get(key_path(endpoint, k)))
            if got and str(got[0].get(key)) != str(k):
                raise ErpApiError("the lookup answered with a different record")
        except ErpConnectionLimit:
            raise
        except ErpApiError as e:
            unsure.append((k, str(e)[:200]))
            continue
        if not got:
            gone.append(k)
            continue
        # still there: save what the ERP returned now, like any changed record
        headers[k] = {c: v for c, v in got[0].items() if c not in child_names}
        fresh[k] = row_hash(headers[k], child_names)
        if complete(got[0]):
            inline[k] = got[0]
        changed.append(k)
    deleted = gone
    if unsure:
        stats["warnings"].append(
            f"{len(unsure)} records missing from the list were NOT deleted: the ERP could not be asked about them; "
            f"first error: {unsure[0]}"
        )
    if not has_date and int(cfg.get("recheck_days") or 0) > 0:
        print(f"   {endpoint}: re-check skipped: this table has no dates", flush=True)
    if has_date and int(cfg.get("recheck_days") or 0) > 0:
        since = (
            parse_day("today") - dt.timedelta(days=int(cfg["recheck_days"]))
        ).isoformat()
        seen = set(changed) | set(null_hash)  # no stored hash: only a backfill run fetches those
        recent = [
            k
            for k in fresh
            if k not in seen and str(headers[k].get("docdate"))[:10] >= since
        ]
        changed += recent
        forced += len(recent)
        print(
            f"   {endpoint}: re-checking {len(recent):,} unchanged-looking records dated from {since}",
            flush=True,
        )
    print(
        f"   {endpoint}: absent {len(absent):,}, null hash {len(null_hash):,} ({backfilled:,} backfilled), "
        f"different hash {len(different_hash):,}, matching {len(matching):,}, forced re-check {forced:,} -> "
        f"{len(changed):,} to fetch, {len(deleted):,} deleted",
        flush=True,
    )

    # keys that failed before go first. One the delete check confirmed gone is dropped; one with no stored
    # hash waits for a backfill run, like any other
    retry = [norm(k) for k in read_retry(storage, cfg, endpoint)]
    pending = set(retry) - set(deleted)
    waiting, chosen = set(null_hash), set(changed)
    first = [k for k in retry if k in pending and (k not in waiting or k in chosen)]
    if first:
        print(f"   {endpoint}: {len(first):,} records that failed earlier go first", flush=True)
    changed = list(dict.fromkeys(first + changed))
    if len(pending) != len(set(retry)):
        write_retry(storage, cfg, endpoint, pending)
    vanished = []

    # 3. fetch lines for new/changed records, chunk by chunk, saving each chunk to Azure
    chunk = max(1, int(cfg["chunk_size"]))
    saved, failed_total, t_lines = 0, [], time.time()
    for i in range(0, len(changed), chunk):
        keys = changed[i : i + chunk]
        detail = {k: inline[k] for k in keys if k in inline}
        need = [k for k in keys if k not in inline and (children or k not in headers)]
        failed, limit_error = [], None
        if need:
            pool = ThreadPoolExecutor(max_workers=cfg["max_workers"])
            try:
                futs = {pool.submit(client.get, key_path(endpoint, k)): k for k in need}
                for n_done, f in enumerate(as_completed(futs), 1):
                    k = futs[f]
                    try:
                        payload = f.result()
                        got = records_of(payload)
                        if not got and k not in headers and payload == {"data": []}:
                            vanished.append(k)  # an old failure the ERP says it no longer has: nothing to retry
                        elif not got:
                            raise ErpApiError("empty or missing detail response")
                        elif str(got[0].get(key)) != str(k):
                            raise ErpApiError("the detail answered with a different record")
                        else:
                            detail[k] = got[0]
                    except ErpConnectionLimit as e:
                        limit_error = e
                        pool.shutdown(wait=False, cancel_futures=True)
                        break
                    except Exception as e:  # noqa: BLE001 - keep going, retried next run
                        failed.append((k, str(e)[:200]))
                    if n_done % 50 == 0:
                        overall = i + n_done
                        rate = overall / max(time.time() - t_lines, 1)
                        left = (len(changed) - overall) / rate if rate else 0
                        bar = "#" * int(20 * overall / len(changed))
                        print(
                            f"   {endpoint}: [{bar:<20}] {overall:,}/{len(changed):,} "
                            f"({100 * overall / len(changed):.0f}%) | {rate:.1f}/s | about {_fmt_secs(left)} left",
                            flush=True,
                        )
            except BaseException:
                pool.shutdown(wait=False, cancel_futures=True)
                raise
            pool.shutdown()
        for k in keys:
            if k in detail and k not in headers:  # queued from an earlier run, not in this listing
                headers[k] = {c: v for c, v in detail[k].items() if c not in child_names}
                fresh[k] = row_hash(headers[k], child_names)
        bad = {k for k, _ in failed}
        failed_total += failed
        keys = [k for k in keys if k not in bad and k in headers and (not children or k in detail)]
        if keys:
            now = dt.datetime.now(dt.UTC)
            try:
                stats["child_rows"] += save_chunk(
                    storage,
                    cfg,
                    spec,
                    endpoint,
                    keys,
                    headers,
                    fresh,
                    detail,
                    key_type,
                    now,
                    stats["warnings"],
                )
            except Exception:  # e.g. a number too large: queue these, or they are lost once the period moves on
                write_retry(storage, cfg, endpoint, pending | set(keys) | bad)
                raise
        saved += len(keys)
        still = (pending - set(keys) - set(vanished)) | bad  # a key leaves only once its header and lines are saved
        if still != pending:
            pending = still
            write_retry(storage, cfg, endpoint, pending)
        write_lock(storage, f"{staging_prefix(cfg, endpoint)}/RUNNING")
        if limit_error is not None:
            print(
                f"   {endpoint}: STOPPED (ERP overloaded) after saving {saved:,} records to Azure. "
                f"Run again later; it resumes from there.",
                flush=True,
            )
            raise limit_error
        done = min(i + chunk, len(changed))
        rate = done / max(time.time() - t_lines, 1)
        print(
            f"   {endpoint}: saved {saved:,}/{len(changed):,} to Azure ({100 * done / len(changed):.0f}%) "
            f"| about {_fmt_secs((len(changed) - done) / rate if rate else 0)} left",
            flush=True,
        )
    if vanished:
        stats["warnings"].append(
            f"{len(vanished)} queued records no longer exist in the ERP and were dropped from the retry list"
        )
    if failed_total:
        stats["warnings"].append(
            f"{len(failed_total)} records failed ({fail_causes(failed_total)}) and are queued for retry; "
            f"first error: {failed_total[0]}"
        )

    # 4. merge the chunks into the current files
    print(
        f"   {endpoint}: merging into {cfg['base_path']}/{spec['table']}.parquet ...",
        flush=True,
    )
    t_fetched = time.time()
    total = merge(storage, cfg, spec, endpoint, deleted, key_type)
    print(
        f"   {endpoint}: TIMING list {_fmt_secs(t_listed - t_start)}, compare {_fmt_secs(t_lines - t_listed)}, "
        f"details {_fmt_secs(t_fetched - t_lines)}, merge {_fmt_secs(time.time() - t_fetched)}",
        flush=True,
    )
    if failed_total and not saved:  # an outage or a revoked key must not look like a good run
        raise ErpApiError(
            f"{endpoint}: all {len(failed_total)} line-item fetches failed, nothing new was saved "
            f"({fail_causes(failed_total)}); first error: {failed_total[0]}"
        )
    stats["changed"], stats["deleted"], stats["total"] = saved, len(deleted), total
    stats["failed"] = len(failed_total)
    if saved:
        per = (time.time() - t_lines) / saved
        print(
            f"   {endpoint}: TIMING {per:.2f}s per record -> about {_fmt_secs(per * 10_000)} per 10,000 records "
            f"at max_workers={cfg['max_workers']}",
            flush=True,
        )
    return stats


# ============================================================================ run


def load_catalog():
    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(here, "erp_catalog.json")
    if not os.path.exists(path):
        sys.exit(f"erp_catalog.json not found next to this script ({path}).")
    with open(path) as f:
        return json.load(f)


def erp_client(cfg):
    import keyring

    ak = keyring.get_password(cfg["keychain_service"], "access_key")
    sk = keyring.get_password(cfg["keychain_service"], "secret_key")
    if not ak or not sk:
        sys.exit(
            f"ERP keys not found in Keychain (service '{cfg['keychain_service']}'). Store them first."
        )
    return ErpClient(
        cfg["api_host"],
        ak,
        sk,
        cfg["api_region"],
        cfg["api_service"],
        pause=float(cfg["pause_seconds"]),
        limit_wait_min=float(cfg["limit_wait_minutes"]),
    )


def azure_storage(cfg):
    import re

    account, container = (
        str(cfg["storage_account"]).strip(),
        str(cfg["container"]).strip(),
    )
    if "CHANGE_ME" in (account, container):
        sys.exit("Set storage_account and container in customers/<name>/customer.json first.")
    if not re.fullmatch(r"[a-z0-9]{3,24}", account):
        sys.exit(
            f'storage_account "{account}" is not valid: use only the account NAME (3-24 lowercase letters/numbers), '
            f"not a URL. Find it in Azure Portal > Storage accounts."
        )
    if not re.fullmatch(r"[a-z0-9](?!.*--)[a-z0-9-]{1,61}[a-z0-9]", container):
        sys.exit(
            f'container "{container}" is not valid: 3-63 lowercase letters, numbers and hyphens only '
            f'(no capitals, underscores, spaces or "/"). Folders go in base_path. '
            f"Copy the exact name from Azure Portal > your storage account > Containers."
        )
    return AdlsStorage(account, container)


def check(cfg):
    print("1/2 ERP ...", flush=True)
    client = erp_client(cfg)
    try:
        print("    ERP answered:", json.dumps(client.get("/version"))[:200])
    finally:
        client.close()
    print("2/2 Azure ...", flush=True)
    storage = azure_storage(cfg)
    print(f"    signed in to Azure as: {storage.signed_in_as()}")
    print(f"    target: {storage.where}/{cfg['base_path']}")
    test = f"{cfg['base_path']}/_check/hello.txt"
    try:
        storage.write(test, b"old")
        storage.write(test, b"ok")  # a second time: every save replaces a file by renaming over it
    except Exception as e:
        if "AuthorizationPermissionMismatch" in str(e):
            sys.exit(
                "    NOT ALLOWED: this account can reach the container but may not write files.\n"
                "    Give it the role 'Storage Blob Data Contributor' on the storage account or container,\n"
                "    wait 5-10 minutes, then run again."
            )
        if "AuthorizationFailure" in str(e):
            sys.exit(
                "    BLOCKED: the storage account's network firewall does not allow this computer.\n"
                "    Ask the Azure admin to allow your IP address (Storage account > Networking)."
            )
        raise
    assert storage.read(test) == b"ok"
    storage.delete(test)
    storage.delete_folder(f"{cfg['base_path']}/_check")
    print(
        f"    Azure OK: wrote, read and deleted a test file in {storage.where}/{cfg['base_path']}"
    )
    print("\nAll good. Set mode to 'sync' to copy data.")


def main(cfg=SETTINGS):
    print(
        f"Running: mode={cfg['mode']}, modules={cfg['modules']}, "
        f"period={cfg['date_from'] or '(full history)'} to {cfg['date_to'] or cfg['date_from'] or '-'}, "
        f"max_workers={cfg['max_workers']}, chunk_size={cfg['chunk_size']}\n",
        flush=True,
    )
    if cfg["mode"] == "check":
        return check(cfg)
    catalog = load_catalog()
    syncable = [e for e, m in catalog.items() if m["kind"] != "report"]
    wanted = str(cfg["modules"]).strip()
    if wanted.upper() == "ALL":
        modules = sorted(syncable, key=lambda e: (catalog[e]["kind"] == "document", e))
    else:
        modules = [m.strip().lower() for m in wanted.split(",") if m.strip()]
    unknown = [m for m in modules if m not in syncable]
    if unknown:
        sys.exit(f"Unknown modules: {unknown}. Valid: {', '.join(sorted(syncable))}")
    storage = azure_storage(cfg)
    print(f"Writing to {storage.where}/{cfg['base_path']}\n")
    client = erp_client(cfg)
    ok = []  # tables that finished
    try:
        for m in modules:
            print(f"-> {m} ...", flush=True)
            try:
                s = sync_module(client, storage, catalog, m, cfg)
                print(
                    f"   done: fetched {s['fetched']:,}, saved {s['changed']:,}, deleted {s['deleted']:,}, "
                    f"line rows {s['child_rows']:,}, failed {s['failed']:,}; {s['total']:,} records now in {m}.parquet"
                )
                for wmsg in s["warnings"]:
                    print("   WARNING:", wmsg)
                if s["failed"]:  # the good records are in Azure, but the table is incomplete: do not publish it
                    print(f"FAILED: {m}: {s['failed']:,} records could not be fetched; not pushed to Databricks")
                else:
                    ok.append(m)
            except ErpConnectionLimit as e:
                print("STOPPED:", e)
                break  # the ERP is full: do not start the next table
            except Exception as e:  # noqa: BLE001 - continue with the next table
                print(f"FAILED: {type(e).__name__}: {str(e)[:1000]}")
    finally:
        client.close()
        print("\nERP connections closed.", flush=True)
    failures = [m for m in modules if m not in ok]  # failed or never started: not pushed, its file may not match the ERP
    push, held = publishable(ok) if cfg.get("push_databricks") else ([], [])
    if held:
        print("\n" + held_message(held))
    if push:  # never push an empty list: an empty `only` would load every table
        try:
            push_databricks(cfg, storage, catalog, push)
        except (Exception, SystemExit) as e:  # noqa: BLE001 - the Azure part is already saved: report (also a missing token, which exits), do not hide it
            print(f"Databricks push FAILED: {type(e).__name__}: {str(e)[:500]}")
            failures.append("databricks push")
    if failures:
        sys.exit(
            f"Did not finish: {failures}. Saved chunks stay in Azure; run again to resume."
        )


def cli(argv=None):
    """Command line -> the settings for main()."""
    p = argparse.ArgumentParser(description="SQL Account ERP -> Azure. Run settings are in SETTINGS at the top of this file.",
                                allow_abbrev=False)
    p.add_argument("--customer", default=customer.DEFAULT, help="folder name under customers/ (default: %(default)s)")
    p.add_argument("--backfill-null-hash", type=int, default=SETTINGS["backfill_null_hash"], metavar="N",
                   help="off-peak: fetch up to N records per table that have no _row_hash (default: %(default)s)")
    args = p.parse_args(argv)
    if args.backfill_null_hash < 0:
        p.error("--backfill-null-hash must be 0 or more")
    name = args.customer
    dbx = customer.databricks_settings(name)  # carried along so that the Databricks push targets the same customer
    return {**SETTINGS, **customer.sync_settings(name), **{k: dbx[k] for k in ("catalog", "schema", "host")},
            "backfill_null_hash": args.backfill_null_hash}


if __name__ == "__main__":
    main(cli())
