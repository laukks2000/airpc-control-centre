"""Offline checks of the Databricks side (engine/databricks_load.py apply_changes): the manifests are the ones the
server really writes. Everything except the Spark statements, which need a cluster (skipped here: no pyspark).

Run:  uv run python firebird-sync/tests/test_apply_changes.py
"""

import datetime as dt
import importlib.util
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ENGINE = os.path.join(HERE, "..", "..", "engine")
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, ENGINE)
import test_firebird_sync as T  # the same fake Firebird

spec = importlib.util.spec_from_file_location("databricks_load", os.path.join(ENGINE, "databricks_load.py"))
db = importlib.util.module_from_spec(spec)
spec.loader.exec_module(db)


def two_runs():
    w = T.World()
    w.run("full")
    w.run("incremental")
    for i, (k, q) in enumerate(((3, "80"), (1, "7")), start=1):
        w.now += dt.timedelta(minutes=5)
        w.db.execute("UPDATE SL_SODTL SET QTY=? WHERE DOCKEY=? AND SEQ=1", (q, k))
        w.db.execute("UPDATE SL_SO SET LASTMODIFIED=? WHERE DOCKEY=?", (w.marker(w.now) - 10, k))
        w.run("incremental")
    return w


def check_verify_and_chain():
    w = two_runs()
    store = db.LocalStore(w.st.root)
    names = store.manifests()
    assert len(names) == 2 and db.pending(names, None) == names and db.pending(names, names[0]) == names[1:]
    docs, err = db.verified_prefix(store, names, None)
    assert [d["name"] for d in docs] == names and err is None and docs[1]["prior"] == names[0]
    # a damaged file in the second manifest: the first is still applied, nothing from the second
    path = docs[1]["files"][0]["path"]
    with open(os.path.join(w.st.root, path), "ab") as f:
        f.write(b"x")
    docs, err = db.verified_prefix(store, names, None)
    assert [d["name"] for d in docs] == names[:1] and names[1] in err and "sha256" in err, err
    # a missing manifest (a gap) stops at the manifest that no longer follows
    os.remove(os.path.join(w.st.root, f"erp_raw/_changes/_manifests/{names[0]}"))
    docs, err = db.verified_prefix(store, db.LocalStore(w.st.root).manifests(), None)
    assert docs == [] and "follows" in err, err
    print("verify OK: sha256, bytes, rows and the prior chain are checked; a bad manifest stops the apply at it")


def check_plan_and_sql():
    w = two_runs()
    store = db.LocalStore(w.st.root)
    docs, _ = db.verified_prefix(store, store.manifests(), None)
    plan = db.plan_batch(docs)
    ep = plan["salesorder"]
    assert ep["header"]["table"] == "salesorder" and ep["header"]["key"] == "dockey" and len(ep["header"]["files"]) == 2
    assert ep["header"]["children"] == {"salesorder_sdsdocdetail": {"key": "dtlkey"}} and len(ep["lines"]["salesorder_sdsdocdetail"]["files"]) == 2
    sql = db.header_merge_sql("c.s.salesorder", "dockey", ["dockey", "docno", "_row_hash", "_synced_at", "_op", "_run_id"])
    assert sql.index("THEN DELETE") < sql.index("THEN UPDATE") < sql.index("THEN INSERT"), "the DELETE clause must come first"
    assert "<=>" in sql and "SET *" not in sql and "t.docno = s.docno" in sql and "t.dockey" not in sql.split("UPDATE SET")[1].split("WHEN")[0]
    assert "_op," not in sql.split("INSERT")[1] and "t._row_hash = s._row_hash" in sql and "t._synced_at IS NULL" in sql
    asql = db.api_merge_sql("c.s.salesorder", "dockey", ["dockey", "a1", "_synced_at", "_run_id"])
    assert asql.endswith("UPDATE SET t.a1 = s.a1") and "INSERT" not in asql and "_synced_at" not in asql
    order = db.order_endpoints({"salesorder": {"header": {"table": "salesorder"}}, "agent": {"header": {"table": "agent"}},
                                "deliveryorder": {"header": {"table": "deliveryorder"}}, "area": {"header": {"table": "area"}}})
    assert order == ["agent", "area", "deliveryorder", "salesorder"], order  # the publish-together group last, as one step
    print("plan OK: files grouped per endpoint with their lines; MERGE text: DELETE first, NULL-safe hash test, named columns only")


def check_apply_flow():
    w = two_runs()
    store = db.LocalStore(w.st.root)
    cfg = {"catalog": "c", "schema": "s"}
    seen = []
    real = db.apply_endpoint
    db.apply_endpoint = lambda spark, tgt_of, ep, say=print: (seen.append(ep["header"]["table"]), [ep["header"]["table"], *ep["header"]["children"]])[1]
    try:
        assert db.apply_changes(None, cfg, store, say=lambda *a: None) == 2 and seen == ["salesorder"]
        done = store.applied()
        assert done["last"] == store.manifests()[-1] and set(done["tables"]) == {"salesorder", "salesorder_sdsdocdetail"}
        assert not os.path.exists(os.path.join(w.st.root, "erp_raw/_changes/APPLYING")), "the apply lock was left behind"
        assert db.apply_changes(None, cfg, store, say=lambda *a: None) == 0 and seen == ["salesorder"], "applied twice"
        # a failure while applying leaves the checkpoint where it was
        w.now += dt.timedelta(minutes=5)
        w.db.execute("UPDATE SL_SO SET LASTMODIFIED=? WHERE DOCKEY=2", (w.marker(w.now) - 10,))
        w.run("incremental")
        db.apply_endpoint = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("spark went away"))
        try:
            db.apply_changes(None, cfg, store, say=lambda *a: None)
            raise SystemExit("a failed apply was not raised")
        except RuntimeError:
            pass
        assert store.applied() == done and not os.path.exists(os.path.join(w.st.root, "erp_raw/_changes/APPLYING"))
        # another apply running: this one does nothing
        assert store.take_lock() and db.apply_changes(None, cfg, store, say=lambda *a: None) == 0
        store.release_lock()
        # compaction (server) only folds what the checkpoint covers
        names = store.manifests()
        assert len(names) == 3 and w.compact()["manifests"] == 2, "the third manifest is not applied: it must not be folded"
        assert json.loads(w.st.read("erp_raw/_state/salesorder.json"))["compacted_through"] == names[1]
    finally:
        db.apply_endpoint = real
    print("apply OK: in order, once, checkpoint moves only after the tables committed, one applier at a time")


if __name__ == "__main__":
    check_verify_and_chain()
    check_plan_and_sql()
    check_apply_flow()
    try:
        import pyspark  # noqa: F401
    except ImportError:
        print("pyspark tests skipped: pyspark is not installed here (the MERGE and REPLACE WHERE statements have not run)")
    print("\napply_changes tests OK")
