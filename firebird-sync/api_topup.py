"""API top-up: fills the "api" columns (map: resolve.<column>.api) that Firebird does not have, from the ERP API.

OFF by default (site.json apiTopUp). Turning it on puts the ERP's access key on this server (in the Windows credential
store) and makes this computer call the ERP: read the README first. The ERP runs out of memory after ~2,700 requests,
so the calls are small and capped:

  * one GET /<endpoint>/<key> per key, one worker, pauseSeconds between calls, at most apiMaxCallsPerRun per run and
    apiMaxCallsPerDay per UTC day (counted in erp_raw/_state/_api_budget.json)
  * ErpConnectionLimit (connection limit or out of memory) stops the top-up until the next UTC day. The Firebird path
    is not affected: it runs before this and never waits for it
  * the keys come from the manifests of the incremental runs (their upserted headers), queued per endpoint in
    erp_raw/_retry/<endpoint>.apitopup.json, oldest first; what the budget does not reach waits there
  * the result is erp_raw/_changes/<table>/<run_id>.api.parquet (the key and the api columns; header rows by key,
    line rows by dtlkey/autokey), listed in a manifest of its own. Databricks updates ONLY those columns.
"""

import datetime as dt
import json

import changes
import erp_api
import erp_core as ec

BUDGET = "_state/_api_budget.json"


def api_columns(t):
    """({header api columns}, {line table: api columns}) for a Table, from its resolve rules."""
    pick = lambda entry: sorted(c for c, r in entry["resolve"].items() if r["kind"] == "api")
    return pick(t.head), {c["table"]: pick(e) for c, e in zip(t.spec["children"].values(), t.lines.values(), strict=True)}


def _read_json(storage, path):
    if not storage.exists(path):
        return None, None
    data, etag = storage.read_etag(path)
    return json.loads(data), etag


def _write_json(storage, path, doc, etag):
    data = json.dumps(doc, sort_keys=True).encode()
    return storage.create(path, data) if etag is None else storage.replace(path, data, etag)


def enqueue(storage, ecfg, ts, budget, say):
    """Add the keys of manifests newer than budget["queued_through"] to the per-endpoint queues. The first time ever,
    start from the newest manifest: history is not topped up (that would be thousands of calls)."""
    names = changes.manifest_names(storage, ecfg)
    if budget.get("queued_through") is None:
        budget["queued_through"] = names[-1] if names else ""
        return
    mine = {t.name: t for t in ts if any(api_columns(t)[0]) or any(api_columns(t)[1].values())}
    last = budget["queued_through"]
    for n in names:
        if last and changes.seq_of(n) <= changes.seq_of(last):
            continue
        for f in changes.read_manifest(storage, ecfg, n)["files"]:
            t = mine.get(f["table"])
            if t and f["kind"] == "header":
                q = f"{ecfg['base_path']}/_retry/{t.endpoint}.apitopup.json"
                doc, etag = _read_json(storage, q)
                doc = doc or {"keys": []}
                have = {k["k"] for k in doc["keys"]}
                tab = ec.read_parquet(storage, f["path"], columns=[t.key, "_op"])
                for k, op in zip(tab[t.key].to_pylist(), tab["_op"].to_pylist(), strict=True):
                    if op == "upsert" and k not in have:
                        doc["keys"].append({"k": k, "at": n})
                        have.add(k)
                if not _write_json(storage, q, doc, etag):
                    raise changes.CommitBusy(f"{q} changed under us: top-up stops, nothing is lost")
        budget["queued_through"] = n


def rows_from(t, rec, run_id, now):
    """(header api row, [line api rows]) from one detail record. Values are typed like the base files."""
    hcols, lcols = api_columns(t)
    meta = {"_synced_at": now, "_run_id": run_id}

    def typed(table, row, cols):
        out = {}
        for c in cols:
            try:
                out[c] = ec.convert(row.get(c), t.types[table].get(c, "STRING"))
            except (ValueError, OverflowError, TypeError, ArithmeticError):
                out[c] = None
        return out

    head = {t.key: rec.get(t.key), **typed(t.name, rec, hcols), **meta} if hcols else None
    lines = []
    for cn, c in t.spec["children"].items():
        tb, k2 = c["table"], t.line_key[c["table"]]
        if lcols[tb] and k2:
            lines += [(tb, {k2: ln.get(k2), "_parent_key": rec.get(t.key), **typed(tb, ln, lcols[tb]), **meta})
                      for ln in rec.get(cn) or [] if isinstance(ln, dict)]
    return head, lines


def run(ts, storage, cfg, ecfg, client=None, say=print, now=None):
    """Top up the keys the budget allows. Returns the number of failures (a connection-limit stop is not one)."""
    now = now or dt.datetime.now(dt.UTC)
    ts = [t for t in ts if any(api_columns(t)[0]) or any(api_columns(t)[1].values())]
    if not ts:
        return 0
    today = now.date().isoformat()
    path = f"{ecfg['base_path']}/{BUDGET}"
    budget, etag = _read_json(storage, path)
    budget = budget or {}
    if budget.get("date") != today:
        budget = {**budget, "date": today, "calls": 0, "blocked": False}
    try:
        enqueue(storage, ecfg, ts, budget, say)
    except changes.CommitBusy as e:
        say(f"API top-up skipped: {e}")
        return 0
    left_run = int(cfg["apiMaxCallsPerRun"])
    left_day = int(cfg["apiMaxCallsPerDay"]) - budget["calls"]
    if budget["blocked"] or left_day <= 0 or left_run <= 0:
        say(f"API top-up: {'stopped for today (ERP overloaded)' if budget['blocked'] else 'budget used up for today'}")
        _write_json(storage, path, budget, etag)
        return 0
    client = client or erp_api.client_from(cfg)
    run_id, files, done, failed, calls = changes.new_run_id(now), [], {}, 0, 0
    warnings = []
    try:
        for t in sorted(ts, key=lambda x: x.name):
            q = f"{ecfg['base_path']}/_retry/{t.endpoint}.apitopup.json"
            doc, _ = _read_json(storage, q)
            keys, heads, lines = [k for k in (doc or {"keys": []})["keys"]], [], {}
            took = []
            for item in keys:
                if calls >= min(left_run, left_day):
                    break
                calls += 1
                try:
                    got = erp_api.records_of(client.get(erp_api.key_path(t.endpoint, item["k"])))
                except erp_api.ErpConnectionLimit as e:
                    budget["blocked"] = True
                    say(f"API top-up stopped for today: {str(e)[:160]}")
                    break
                except erp_api.ErpApiError as e:
                    say(f"   {t.name} {item['k']}: {str(e)[:160]} (kept in the queue)")
                    failed += 1
                    continue
                took.append(item)
                if not got or str(got[0].get(t.key)) != str(item["k"]):  # gone, or answered with another record: nothing to fill
                    continue
                h, ls = rows_from(t, got[0], run_id, now)
                if h:
                    heads.append(h)
                for tb, row in ls:
                    lines.setdefault(tb, []).append(row)
            if heads:
                cols = [{"name": t.key, "type": t.key_type}, *[{"name": c, "type": t.types[t.name].get(c, "STRING")} for c in api_columns(t)[0]],
                        {"name": "_synced_at", "type": "TIMESTAMP"}, {"name": "_run_id", "type": "STRING"}]
                ent = changes.write_data(storage, ecfg, t.name, run_id, ec.to_arrow(heads, cols, warnings, t.name), api=True)
                files.append({**ent, "kind": "api_header", "endpoint": t.endpoint, "key": t.key, "cutoff": {}})
            for tb, rows in lines.items():
                k2 = t.line_key[tb]
                cols = [{"name": k2, "type": "BIGINT"}, {"name": "_parent_key", "type": t.key_type},
                        *[{"name": c, "type": t.types[tb].get(c, "STRING")} for c in api_columns(t)[1][tb]],
                        {"name": "_synced_at", "type": "TIMESTAMP"}, {"name": "_run_id", "type": "STRING"}]
                ent = changes.write_data(storage, ecfg, tb, run_id, ec.to_arrow(rows, cols, warnings, tb), api=True)
                files.append({**ent, "kind": "api_line", "endpoint": t.endpoint, "key": k2, "cutoff": {}})
            done[q] = (doc, [k for k in keys if k not in took])
            if budget["blocked"]:
                break
        if files:
            changes.commit(storage, ecfg, run_id, files, {"mode": "api", "map_version": cfg.get("_map_version")})
        for q, (doc, rest) in done.items():  # only after the manifest: a key leaves the queue once its values are listed
            if doc is not None and len(rest) != len(doc["keys"]):
                _write_json(storage, q, {"keys": rest}, storage.read_etag(q)[1])
    except Exception as e:  # noqa: BLE001 - the Firebird path has already finished; this only costs the top-up a retry
        say(f"API top-up FAILED: {type(e).__name__}: {str(e)[:300]}")
        failed += 1
    finally:
        budget["calls"] += calls
        if not _write_json(storage, path, budget, etag):
            say("API top-up: the budget file was changed by another run; this run's calls are not counted there")
    for w in warnings:
        say("   WARNING:", w)
    say(f"API top-up: {calls} calls ({budget['calls']}/{cfg['apiMaxCallsPerDay']} today), {len(files)} files")
    return failed
