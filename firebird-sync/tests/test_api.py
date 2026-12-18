"""Offline checks of the API top-up and the discovery scripts: a fake ERP client, no network, no keys.

Run:  uv run python firebird-sync/tests/test_api.py
"""

import csv
import datetime as dt
import json
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
import api_sample
import api_topup
import changes
import erp_api
import resolve_suggest
import test_firebird_sync as T

ec, fs = T.ec, T.fs


class FakeErp:
    """GET /<endpoint>/<key> answers a record with a docnoex and two lines; /<endpoint> a list. `limit_after` calls, then the overload."""

    def __init__(self, limit_after=None):
        self.paths, self.limit_after = [], limit_after

    def get(self, path, params=None):
        if self.limit_after is not None and len(self.paths) >= self.limit_after:
            raise erp_api.ErpConnectionLimit("out of memory")
        self.paths.append(path)
        parts = path.strip("/").split("/")
        k = int(parts[1]) if len(parts) > 1 else 1
        rec = {"dockey": k, "docno": f"SO-{k}", "docnoex": f"EX{k}", "sdsdocdetail": [{"dtlkey": 10 * k + j, "itemcode": f"I{j}", "companyitemcode": f"CI{10 * k + j}"} for j in (1, 2)]}
        return {"data": [rec]} if len(parts) > 1 else {"pagination": {"limit": 50}, "data": [rec]}


def api_map():
    return T.custom_map(lambda t: (t["salesorder"]["resolve"].update({"docnoex": {"api": True}}),
                                   t["salesorder_sdsdocdetail"]["resolve"].update({"companyitemcode": {"api": True}})))


def world():
    w = T.World(tmap=api_map())
    w.run("full")
    w.run("incremental")
    return w


def edit(w, *keys):
    w.now += dt.timedelta(minutes=5)
    for k in keys:
        w.db.execute("UPDATE SL_SO SET DOCNO=?, LASTMODIFIED=? WHERE DOCKEY=?", (f"E{w.now:%M}-{k}", w.marker(w.now) - 10, k))
    return w.run("incremental")


def top_up(w, client, now, **cfg):
    return api_topup.run([w.t], w.st, {**w.cfg, "apiTopUp": True, **cfg}, w.ecfg, client=client, say=lambda *a: None, now=now)


def check_budget_and_queue():
    w, day = world(), dt.datetime(2026, 1, 1, 12, 0, tzinfo=dt.UTC)
    assert top_up(w, FakeErp(), day) == 0 and not w.st.exists("erp_raw/_retry/salesorder.apitopup.json")  # first call: only sets the cursor
    edit(w, 1, 2, 3)
    erp = FakeErp()
    n_man = len(w.manifests())
    top_up(w, erp, day, apiMaxCallsPerRun=2)
    assert erp.paths == ["/salesorder/1", "/salesorder/2"], erp.paths  # oldest first, capped per run
    left = json.loads(w.st.read("erp_raw/_retry/salesorder.apitopup.json"))["keys"]
    assert [k["k"] for k in left] == [3]
    assert len(w.manifests()) == n_man + 1
    m = changes.read_manifest(w.st, w.ecfg, w.manifests()[-1])
    assert m["mode"] == "api" and {(f["table"], f["kind"]) for f in m["files"]} == {("salesorder", "api_header"), ("salesorder_sdsdocdetail", "api_line")}
    head = [f for f in m["files"] if f["kind"] == "api_header"][0]
    t = ec.read_parquet(w.st, head["path"])
    assert sorted(t.column_names) == ["_run_id", "_synced_at", "dockey", "docnoex"], "an api file carries only the key and the api columns"
    assert head["path"].endswith(".api.parquet")
    # a daily cap: the day's budget is spent, nothing more is called, the queue waits
    erp = FakeErp()
    top_up(w, erp, day, apiMaxCallsPerRun=10, apiMaxCallsPerDay=2)
    assert erp.paths == [] and json.loads(w.st.read("erp_raw/_state/_api_budget.json"))["calls"] == 2
    # the next day it continues, and the queue empties
    top_up(w, erp, day + dt.timedelta(days=1), apiMaxCallsPerRun=10)
    assert erp.paths == ["/salesorder/3"] and json.loads(w.st.read("erp_raw/_retry/salesorder.apitopup.json"))["keys"] == []
    print("api budget OK: oldest keys first, per-run and per-day caps, the queue survives the night, one API manifest per run")


def check_connection_limit_stops_only_the_topup():
    w, day = world(), dt.datetime(2026, 1, 1, 12, 0, tzinfo=dt.UTC)
    top_up(w, FakeErp(), day)
    edit(w, 1, 2, 3)
    erp = FakeErp(limit_after=1)
    assert top_up(w, erp, day, apiMaxCallsPerRun=10) == 0, "an overloaded ERP is a stop, not a failure of the run"
    assert len(erp.paths) == 1 and json.loads(w.st.read("erp_raw/_state/_api_budget.json"))["blocked"]
    assert len(json.loads(w.st.read("erp_raw/_retry/salesorder.apitopup.json"))["keys"]) == 2
    erp2 = FakeErp()
    top_up(w, erp2, day, apiMaxCallsPerRun=10)
    assert erp2.paths == [], "the top-up kept calling an overloaded ERP the same day"
    r = edit(w, 2)  # the Firebird path does not care
    assert r["upserts"] == 1
    top_up(w, erp2, day + dt.timedelta(days=1), apiMaxCallsPerRun=10)
    assert erp2.paths == ["/salesorder/2", "/salesorder/3"], erp2.paths  # key 1 was done; 2 was queued once, not twice
    print("api stop OK: ConnectionLimit blocks the top-up for the day only; the Firebird path and the queue are untouched")


def check_api_values_survive_compaction():
    w, day = world(), dt.datetime(2026, 1, 1, 12, 0, tzinfo=dt.UTC)
    top_up(w, FakeErp(), day)
    edit(w, 3)
    top_up(w, FakeErp(), day)
    w.apply()
    w.compact()
    h, ls = T.key_rows(w.table()), T.key_rows(w.table("salesorder_sdsdocdetail"), "dockey")
    assert h[3][0]["docnoex"] == "EX3" and h[1][0]["docnoex"] is None
    assert sorted((x["dtlkey"], x["companyitemcode"]) for x in ls[3]) == [(31, "CI31"), (32, "CI32")]
    edit(w, 3)  # a later Firebird edit replaces the order and its lines but not the api values
    w.apply()
    w.compact()
    h, ls = T.key_rows(w.table()), T.key_rows(w.table("salesorder_sdsdocdetail"), "dockey")
    assert h[3][0]["docnoex"] == "EX3" and sorted(x["companyitemcode"] for x in ls[3]) == ["CI31", "CI32"], "an api value was lost"
    assert "docnoex" not in w.change_rows()[-1] and "companyitemcode" not in w.change_rows("salesorder_sdsdocdetail")[-1]
    print("api compact OK: api values land in the base file by key/dtlkey and survive a later Firebird edit of the order")


def check_client_and_discovery():
    c = erp_api.ErpClient("https://erp.example/api", "AK", "SK", "r", "svc")
    assert c.http.headers["X-Request-Source"] == "firebird-sync"
    h = erp_api.sigv4_headers("GET", "erp.example", "/x", "", "AK", "SK", "r", "svc")
    assert "SignedHeaders=host;x-amz-date," in h["Authorization"], "the source header must not change what is signed"
    try:
        erp_api.client_from({})
        raise SystemExit("a client was built without its settings")
    except erp_api.ErpApiError as e:
        assert "erpApiHost" in str(e)
    cat = {k: v for k, v in ec.load_catalog().items() if k in ("salesorder", "area")}
    erp = FakeErp()
    rows, stopped = api_sample.sample(erp, cat, pause=0, say=lambda *a: None)
    assert stopped is None and erp.paths == ["/area", "/salesorder"], erp.paths  # one GET per endpoint
    fields = {(tb, f) for _, tb, f in rows}
    assert ("salesorder", "docnoex") in fields and ("salesorder_sdsdocdetail", "companyitemcode") in fields
    assert not any(isinstance(x, (int, float)) for r in rows for x in r[1:]), "names only"
    rows, stopped = api_sample.sample(FakeErp(limit_after=1), cat, pause=0, say=lambda *a: None)
    assert stopped and "stopped at /salesorder" in stopped
    report = [{"table": "salesorder", "missing_no_rule": "docnoex nosuch"}, {"table": "area", "missing_no_rule": "x"}]
    out = resolve_suggest.suggest(report, [{"endpoint": "salesorder", "table": "salesorder", "field": "docnoex"}])
    assert out["salesorder"]["docnoex"]["suggest"] == {"carry": True, "verify": True} and out["salesorder"]["nosuch"]["suggest"] == {"drop": True}
    assert out["area"]["x"]["suggest"] is None
    p = os.path.join(tempfile.mkdtemp(), "r.csv")  # the CSV the server writes feeds the suggester
    w = T.World()
    reps = {"salesorder": fs.fb_map.report_one(T.MAP["salesorder"], ["DOCKEY"])}
    fs.write_report_csv(p, T.MAP, reps)
    row = next(csv.DictReader(open(p)))
    assert row["table"] == "salesorder" and "docno" in row["missing_no_rule"].split() and "changed:drop" in row["resolved"]
    print("discovery OK: one GET per endpoint, names only, stops on the overload; suggestions join the two CSVs and never touch the map")
    del w


if __name__ == "__main__":
    check_budget_and_queue()
    check_connection_limit_stops_only_the_topup()
    check_api_values_survive_compaction()
    check_client_and_discovery()
    print("\napi tests OK")
