"""The ERP API client, copied from engine/erp_sync.py (ErpClient, SigV4, the connection-limit stops) so that this folder
stands alone. GET only: nothing here writes to the ERP. Used by api_topup.py (the server, off by default) and
api_sample.py (the developer Mac). Every request carries a header naming its source, so the ERP's side can tell these
calls apart from the engine's.

If you change the retry or stop rules in erp_sync.py's ErpClient, change them here too.
"""

import datetime as dt
import hashlib
import hmac
import random
import time
from urllib.parse import quote, unquote, urlsplit

import requests

SOURCE = "firebird-sync"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
)
RETRY_STATUS = {429, 500, 502, 503, 504}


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
        source=SOURCE,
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
                "X-Request-Source": source,  # not part of the signature: SigV4 here signs host and x-amz-date only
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


def key_path(endpoint, key_value):
    return f"/{endpoint}/{quote(str(key_value), safe='')}"


def client_from(cfg):
    """An ErpClient from site.json (host, region, service) and the ERP keys in the OS key store (Windows Credential
    Manager on the server). The keys are never in a file, an argument or a log."""
    import keyring

    need = [k for k in ("erpApiHost", "erpApiRegion", "erpApiService", "erpKeychainService") if not cfg.get(k)]
    if need:
        raise ErpApiError(f"site.json needs {need} to talk to the ERP API")
    ak = keyring.get_password(cfg["erpKeychainService"], "access_key")
    sk = keyring.get_password(cfg["erpKeychainService"], "secret_key")
    if not ak or not sk:
        raise ErpApiError(f"ERP keys not found in the key store (service '{cfg['erpKeychainService']}'). Store them first.")
    return ErpClient(cfg["erpApiHost"], ak, sk, cfg["erpApiRegion"], cfg["erpApiService"], pause=float(cfg.get("pauseSeconds", 2)))
