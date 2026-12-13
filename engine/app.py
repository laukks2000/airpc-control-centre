"""Web form for erp_sync.py and databricks_load.py settings. Runs on your Mac (it needs your Keychain and `az login`).

Run:   uv run python engine/app.py      then open http://127.0.0.1:8765
"""

import json
import re
import signal
import subprocess
import sys
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import databricks_load as dl
import erp_sync as es

HERE = Path(__file__).parent
ALL_MODULES = es.load_catalog()
CATALOG = {k: v["kind"] for k, v in ALL_MODULES.items() if v["kind"] != "report"}
JOBS = {"erp_sync": es, "databricks": dl}
NAME = re.compile(r"\w+")  # catalog/schema go into SQL text: letters, digits, underscore only
DATE = re.compile(r"(\d{4}-\d{2}-\d{2}|today|yesterday|auto)?")
RUN = {"procs": [], "stop": threading.Event(), "log": [], "done": threading.Event(), "code": None}  # one run at a time
RUN["done"].set()
LIMITS = {"max_workers": (1, 10), "delete_guard_pct": (1, 100)}  # guard 0 = no guard
STOP_GRACE = 20  # seconds a job gets to stop by itself before it is killed
MAX_CONNECTIONS = 10  # tasks x workers per task; the ERP allows 26, shared with staff
HOST = re.compile(r"[\w.-]+\.azuredatabricks\.net")  # the token is sent to this host: never anything else


def running():
    """True until the run has exited AND its last output line is in the log."""
    return not RUN["done"].is_set()
LOCK = threading.Lock()  # one POST at a time
PROCS = threading.Lock()  # so that nothing new starts once a stop was asked


def tables(modules):
    """The picked tables, each one once: two tasks must never work on the same table."""
    if modules.upper() == "ALL":  # same order as erp_sync.main
        return sorted(CATALOG, key=lambda m: (CATALOG[m] == "document", m))
    out = list(dict.fromkeys(m.strip().lower() for m in modules.split(",") if m.strip()))
    unknown = [m for m in out if m not in CATALOG]
    if unknown or not out:
        raise ValueError(f"unknown tables: {unknown}" if unknown else "pick at least one table")
    return out


def clean(job, raw):
    """Keep only the job's known keys, coerced to the type of the default; anything else is a 400."""
    if job not in JOBS:
        raise ValueError("unknown job")
    mod, cfg = JOBS[job], {}
    for k, default in mod.SETTINGS.items():
        v = raw.get(k, default)
        if isinstance(default, bool):
            v = v is True
        elif isinstance(default, int):
            v = int(v)
            lo, hi = LIMITS.get(k, (0, 10**9))
            if not lo <= v <= hi:
                raise ValueError(f"{k} must be {lo} to {hi}")
        else:
            v = str(v).strip()
        if k in ("date_from", "date_to", "history_start") and not DATE.fullmatch(v):
            raise ValueError(f"{k}: use YYYY-MM-DD, today, yesterday or blank")
        cfg[k] = v
    if job == "erp_sync":
        if cfg["mode"] not in ("check", "sync"):
            raise ValueError("mode must be check or sync")
        if cfg["mode"] == "sync" and not cfg["modules"]:
            raise ValueError("pick at least one table")
        cfg["tasks"] = int(raw.get("tasks", 1))  # the web form's own setting: tables pulled at the same time
        if cfg["tasks"] < 1 or cfg["tasks"] * cfg["max_workers"] > MAX_CONNECTIONS:
            raise ValueError(f"tasks x workers per task must be 1 to {MAX_CONNECTIONS}")
        if cfg["mode"] == "sync" and cfg["tasks"] > 1:
            cfg["modules"] = ",".join(tables(cfg["modules"]))
        if cfg["push_databricks"]:
            cfg.update(conn(raw))
        return cfg
    cfg.update(conn(raw))
    if not cfg["source"].startswith("abfss://"):
        raise ValueError("source must start with abfss://")
    wanted = str(raw.get("modules", "ALL")).strip()  # the page picks ERP modules; the files are the header + its line tables
    mods = [] if wanted.upper() == "ALL" else [m.strip().lower() for m in wanted.split(",") if m.strip()]
    if wanted.upper() != "ALL" and not mods:
        raise ValueError("pick at least one table")
    unknown = [m for m in mods if m not in CATALOG]
    if unknown:
        raise ValueError(f"unknown tables: {unknown}")
    cfg["only"] = es.push_tables(ALL_MODULES, mods)
    return cfg


def conn(raw):
    """Databricks catalog, schema and host from the form. They go into SQL text and the token goes to the host: check them."""
    out = {k: str(raw.get(k, dl.SETTINGS[k])).strip() for k in ("catalog", "schema", "host")}
    for k in ("catalog", "schema"):
        if not NAME.fullmatch(out[k]):
            raise ValueError(f"{k}: letters, digits and _ only")
    if not HOST.fullmatch(out["host"]):
        raise ValueError("host must look like adb-123.8.azuredatabricks.net")
    return out


def add_log(*entries):
    """Add to the run's log; each non-blank line starts with the time it arrived."""
    now = time.strftime("%H:%M:%S")
    RUN["log"] += [re.sub(r"(?m)^(?=.*\S)", f"{now} ", e) for e in entries]


def spawn(job, cfg):
    """Start one job as its own process; None if a stop was asked."""
    # Stop = SIGINT (Ctrl+Break on Windows). The job's own `finally` blocks run (erp_sync releases its Azure lock), then we leave at once:
    # without os._exit Python waits for the busy worker threads and Stop would look dead for minutes.
    code = ("import os,signal,sys,json\n"
            "print('JOBPID', os.getpid(), flush=True)\n"  # the pid its locks carry: a Windows venv's python.exe is only a launcher
            f"import {JOBS[job].__name__} as m\n"
            "signal.signal(signal.SIGINT, signal.default_int_handler)\n"  # a launcher in the background hands us SIGINT ignored
            "hasattr(signal, 'SIGBREAK') and signal.signal(signal.SIGBREAK, signal.default_int_handler)\n"  # Windows Stop
            "try: m.main({**m.SETTINGS, **json.loads(sys.argv[1])})\n"
            "except KeyboardInterrupt: print('\\nStopped.', flush=True); os._exit(130)")
    with PROCS:
        if RUN["stop"].is_set():
            return None
        p = subprocess.Popen(
            [sys.executable, "-u", "-X", "utf8", "-c", code, json.dumps(cfg)],  # utf8: Windows would use cp1252
            cwd=HERE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
            creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),  # Windows: Ctrl+Break reaches this job only
        )
        p.job, p.cfg, p.job_pid = job, cfg, p.pid
        RUN["procs"].append(p)
    return p


def interrupt(p):
    """One SIGINT per job (a second one could cut its lock release short), then kill it if it hangs."""
    if p.poll() is not None or getattr(p, "interrupted", False):
        return
    p.interrupted = True
    try:  # not kill: lets erp_sync release its Azure lock
        p.send_signal(getattr(signal, "CTRL_BREAK_EVENT", signal.SIGINT))  # Windows cannot send SIGINT to a child
    except OSError:  # Windows without a console
        p.terminate()
    t = threading.Timer(STOP_GRACE, lambda: p.poll() is None and p.kill())
    t.daemon = True  # a normal thread would keep the app alive up to 20 s after Quit
    t.start()  # stuck in a network call: kill it, and pump() then removes its lock


def stop(spare=None):
    """Start nothing new and end every running job (except `spare`, which is already ending)."""
    with PROCS:
        RUN["stop"].set()
        for p in RUN["procs"]:
            if p is not spare:
                interrupt(p)


def clear_locks(job, cfg, pid):
    """A stopped job may not have released its table: remove the lock it left. Only call once it has exited."""
    if job != "databricks" and not (job == "erp_sync" and cfg["mode"] == "sync"):
        return
    try:
        where = dl.lock_targets(cfg, ALL_MODULES)[0] if job == "databricks" else cfg
        removed = es.clear_locks(es.azure_storage(where), where, pid)
        add_log(*[f"Removed the lock left in Azure: {path}\n" for path in removed] or ["No lock left behind.\n"])
    except (Exception, SystemExit) as e:  # azure_storage exits on a bad name
        add_log("WARNING: could not check for a leftover lock (_staging/<table>/RUNNING in Azure): "
                          f"{type(e).__name__}: {str(e)[:300]}\n")


def pump(p, label="", on_full=None):
    """Copy a job's output into the log until it ends; returns its exit code (130 if it never started)."""
    if not p:
        return 130
    for line in p.stdout:
        if line.startswith("JOBPID "):  # from spawn(), not for the log
            p.job_pid = int(line.split()[1])
            continue
        add_log(label + line)
        if on_full and line.startswith("STOPPED:"):  # erp_sync: the ERP has no connection left
            on_full(p)
    code = p.wait()
    if code == -getattr(signal, "SIGKILL", 9):
        add_log(label + f"WARNING: did not stop within {STOP_GRACE} s and was forced to quit.\n")
    if RUN["stop"].is_set() or code < 0:  # stopped or killed; done before the page says "Stopped"
        clear_locks(p.job, p.cfg, p.job_pid)
    return code


def parallel(cfg):
    """`tasks` tables at a time, one erp_sync process each, then one Databricks push for those that succeeded."""
    names = cfg["modules"].split(",")
    todo, codes, full = list(names), {}, threading.Event()

    def erp_full(p):
        full.set()
        stop(spare=p)

    def task():
        while not RUN["stop"].is_set():
            try:
                m = todo.pop(0)
            except IndexError:
                return
            p = None
            try:
                p = spawn("erp_sync", {**cfg, "modules": m, "push_databricks": False})
                codes[m] = pump(p, f"[{m}] ", erp_full)
                if codes[m] in (130, -signal.SIGINT):
                    RUN["stop"].set()  # Stop or Ctrl+C reached the job: start nothing more
            except Exception:  # noqa: BLE001 - log it and go on with the next table
                add_log(f"[{m}] ERROR:\n{traceback.format_exc()}")
                if p and p.poll() is None:  # nobody reads it any more: it would hang, holding ERP connections
                    p.kill()
                    p.wait()
                    clear_locks(p.job, p.cfg, p.job_pid)

    threads = [threading.Thread(target=task, daemon=True) for _ in range(cfg["tasks"])]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ok = [m for m in names if codes.get(m) == 0]
    failed = [m for m in names if m not in ok]
    push, held = es.publishable(ok) if cfg["push_databricks"] else ([], [])
    if held:
        add_log("\n" + es.held_message(held) + "\n")
    if push:
        dcfg = {**{k: cfg[k] for k in ("catalog", "schema", "host")}, "only": es.push_tables(ALL_MODULES, push),
                "source": f"abfss://{cfg['container']}@{cfg['storage_account']}.dfs.core.windows.net/{cfg['base_path']}"}
        p = spawn("databricks", dcfg)
        if not p:
            add_log(f"\nWARNING: not pushed to Databricks: {push}. Use the Azure to Databricks task.\n")
        else:
            add_log("\nPushing to Databricks ...\n")
            if pump(p) != 0:
                failed.append("databricks push")
    if failed:
        add_log(f"\nDid not finish: {failed}. Saved chunks stay in Azure; run again to resume.\n")
    if RUN["stop"].is_set() and not full.is_set():
        return 130
    return 1 if failed else 0


def start(job, cfg):
    done = threading.Event()
    RUN.update(procs=[], stop=threading.Event(), log=[], done=done, code=None)
    add_log(f"Run started {time.strftime('%Y-%m-%d')}\n")  # the line stamps carry the time only

    def work():
        try:
            if job == "erp_sync" and cfg["mode"] == "sync" and cfg["tasks"] > 1:
                RUN["code"] = parallel(cfg)
            else:
                RUN["code"] = pump(spawn(job, cfg))
        finally:
            add_log(f"\n[finished, exit code {RUN['code']}]\n")
            done.set()

    threading.Thread(target=work, daemon=True).start()


def quit_app(server):
    if running():  # stop the run the safe way first, so its Azure locks are released
        stop()
        if not RUN["done"].wait(30):
            for p in RUN["procs"]:
                p.kill()
            RUN["done"].wait(30)  # the lock clean-up runs after the kill
    server.shutdown()


class H(BaseHTTPRequestHandler):
    def send(self, body, ctype="application/json", code=200):
        b = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")  # the page is edited often: never show an old copy
        self.end_headers()
        self.wfile.write(b)

    def refused(self):
        """403 unless the request names this Mac and comes from our own page (or from no page at all)."""
        ours = [f"{name}:{self.server.server_port}" for name in ("127.0.0.1", "localhost")]
        # Host: another name pointed at this Mac (DNS rebinding). Origin: a page on another site.
        if self.headers.get("Host") in ours and self.headers.get("Origin") in (None, *(f"http://{h}" for h in ours)):
            return False
        self.send({"error": "bad origin"}, code=403)
        return True

    def do_GET(self):
        if self.refused():
            return
        if self.path == "/":
            self.send((HERE / "app.html").read_bytes(), "text/html; charset=utf-8")
        elif self.path == "/api/config":
            self.send({"settings": es.SETTINGS, "dbx": dl.SETTINGS, "modules": CATALOG, "today": es.parse_day("today").isoformat()})
        elif self.path.startswith("/api/log"):
            n = self.path.partition("from=")[2]
            n = int(n) if n.isdigit() else 0
            busy, log = running(), RUN["log"]  # read "running" first: if it is False the log is complete
            self.send({"lines": log[n:], "next": len(log), "running": busy, "code": None if busy else RUN["code"],
                       "stopping": busy and RUN["stop"].is_set()})
        else:
            self.send({}, code=404)

    def do_POST(self):
        if self.refused():
            return
        with LOCK:
            busy = running()
            if self.path == "/api/stop":
                if busy and not RUN["stop"].is_set():
                    add_log("\nStopping ...\n")
                    stop()
                return self.send({"ok": True})
            if self.path == "/api/quit":
                self.send({"ok": True})
                threading.Thread(target=quit_app, args=(self.server,), daemon=True).start()
                return
            if self.path != "/api/run":
                return self.send({}, code=404)
            if busy:
                return self.send({"error": "a run is already going"}, code=409)
            try:
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                raw = json.loads(body)
                job = raw.get("job", "erp_sync")
                start(job, clean(job, raw))
            except (ValueError, TypeError, KeyError) as e:
                return self.send({"error": str(e)}, code=400)
            self.send({"ok": True})

    def log_message(self, *a):
        pass


def _stop_test():
    """Stop must end a job whose worker threads are busy, fast, with exit code 130 (it broke twice before this test)."""
    import os, tempfile, time, types
    d = tempfile.mkdtemp()
    Path(d, "stopjob.py").write_text(  # the engine's own page listing, with an ERP that stops answering
        "import time, erp_sync\nSETTINGS = {}\n"
        "class Slow:\n    def get(self, path, params):\n        if params['offset']: time.sleep(30)\n"
        "        return {'data': [{}] * 50, 'pagination': {'limit': 50}}\n"
        "def main(cfg):\n    print('ready', flush=True)\n    erp_sync.fetch_all(Slow(), '/x', 2)\n")
    sys.path.insert(0, d)
    os.environ["PYTHONPATH"] = d  # the job runs in a child process
    import stopjob
    JOBS["stopjob"] = stopjob
    start("stopjob", {})
    t = time.time()
    while not any("ready" in l for l in RUN["log"]) and time.time() - t < 15:
        time.sleep(0.1)
    time.sleep(0.5)  # let it get into the requests that hang
    stop()
    stopped = RUN["done"].wait(5)
    RUN["procs"][0].kill()  # a failed test must not leave the 30 s job behind
    assert stopped and RUN["code"] == 130, ("Stop did not end the job", RUN["code"], RUN["log"][-3:])
    del JOBS["stopjob"]


def _parallel_test():
    """Tasks run side by side, each table once; a full ERP or a Stop starts nothing more. Fake jobs, no network."""
    import os, tempfile, time
    d = tempfile.mkdtemp()
    Path(d, "fakeerp.py").write_text(
        "import sys, time\nfrom pathlib import Path\nSETTINGS = {}\n"
        "def main(c):\n"
        "    m, d = c['modules'], Path(c['dir'])\n"
        "    (d / ('ran.' + m)).touch(exist_ok=False)\n"
        "    (d / ('live.' + m)).touch()\n"
        "    print('live', len(list(d.glob('live.*'))), flush=True)\n"
        "    time.sleep(1 if m == c['full'] else c['sleep'])\n"
        "    (d / ('live.' + m)).unlink()\n"
        "    if m == c['full']: print('STOPPED: full', flush=True)\n"
        "    if m in (c['full'], c['fail']): sys.exit(1)\n")
    Path(d, "fakedbx.py").write_text("SETTINGS = {}\ndef main(c): print('ONLY', c['only'])\n")
    sys.path.insert(0, d)
    os.environ["PYTHONPATH"] = d
    import fakeerp, fakedbx
    real = dict(JOBS)
    JOBS.update(erp_sync=fakeerp, databricks=fakedbx)
    names = list(CATALOG)[:4]

    def go(sleep, full="", fail="", press_stop=False):
        run_dir = tempfile.mkdtemp()
        start("erp_sync", {"mode": "sync", "modules": ",".join(names), "tasks": 2, "push_databricks": True,
                           "catalog": "c", "schema": "s", "host": "h", "container": "c", "storage_account": "a",
                           "base_path": "b", "dir": run_dir, "sleep": sleep, "full": full, "fail": fail})
        t = time.time()
        while press_stop and sum(" live " in l for l in RUN["log"]) < 2 and time.time() - t < 15:
            time.sleep(0.1)
        if press_stop:
            stop()
        ended = RUN["done"].wait(20)
        stop()  # a failed test must not leave jobs behind
        assert ended, RUN["log"]
        live = [int(l.split()[-1]) for l in RUN["log"] if " live " in l]
        pushed = "".join(l[9:] for l in RUN["log"] if l[9:].startswith("ONLY"))  # [9:] = past the time stamp
        return RUN["code"], sorted(p.name[4:] for p in Path(run_dir).glob("ran.*")), max(live), pushed

    code, ran, peak, pushed = go(0.5, fail=names[1])
    assert (code, ran, peak) == (1, sorted(names), 2), (code, ran, peak, RUN["log"])
    assert pushed.split()[1] == es.push_tables(ALL_MODULES, [names[0], *names[2:]]), pushed
    code, ran, _, pushed = go(30, full=names[0])
    assert (code, ran, pushed) == (1, sorted(names[:2]), ""), (code, ran, RUN["log"])
    code, ran, _, pushed = go(30, press_stop=True)
    assert (code, ran, pushed) == (130, sorted(names[:2]), ""), (code, ran, RUN["log"])
    JOBS.update(real)


def _lock_test():
    """A job that has to be killed leaves its lock: Stop removes it, but no saved chunk and nobody else's lock."""
    global STOP_GRACE
    import datetime as dt, os, socket, tempfile, time
    d = tempfile.mkdtemp()
    Path(d, "lockjob.py").write_text(
        "import signal, time, erp_sync as es\nSETTINGS = {}\n"
        "def main(c):\n"
        "    signal.signal(signal.SIGINT, signal.SIG_IGN)\n"  # a job stuck beyond Stop's reach
        "    st = es.LocalStorage(c['dir'])\n"
        "    es.take_lock(st, c, 'customer')\n"
        "    st.write('b/_staging/customer/1/customer.parquet', b'x')\n"
        "    print('ready', flush=True)\n    time.sleep(30)\n")
    sys.path.insert(0, d)
    os.environ["PYTHONPATH"] = d
    import lockjob
    st = es.LocalStorage(d)
    st.write("b/_staging/supplier/RUNNING", json.dumps(  # another run on this Mac, still going
        {"host": socket.gethostname(), "since": dt.datetime.now(dt.UTC).isoformat(), "pid": 1}).encode())
    real, grace, STOP_GRACE = JOBS["erp_sync"], STOP_GRACE, 1
    JOBS["erp_sync"] = lockjob
    start("erp_sync", {"mode": "sync", "tasks": 1, "modules": "customer", "base_path": "b", "dir": d})
    t = time.time()
    while not any("ready" in l for l in RUN["log"]) and time.time() - t < 15:
        time.sleep(0.1)
    stop()
    ended = RUN["done"].wait(10)
    JOBS["erp_sync"], STOP_GRACE = real, grace
    assert ended, RUN["log"]
    assert not st.exists("b/_staging/customer/RUNNING"), ("the lock was left behind", RUN["log"])
    assert st.exists("b/_staging/customer/1/customer.parquet") and st.exists("b/_staging/supplier/RUNNING"), RUN["log"]


def _host_test():
    """Only our own page on this Mac is answered."""
    import http.client
    server = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_port

    def status(method, host, origin=None):
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        c.putrequest(method, "/api/nothing", skip_host=True)
        for name, value in (("Host", host), ("Origin", origin), ("Content-Length", "0")):
            if value is not None:
                c.putheader(name, value)
        c.endheaders()
        code = c.getresponse().status
        c.close()
        return code

    try:
        for method in ("GET", "POST"):  # 404 = let through: the path does not exist
            assert status(method, f"127.0.0.1:{port}") == status(method, f"localhost:{port}") == 404
            assert status(method, f"evil.example.com:{port}") == status(method, None) == 403
        assert status("POST", f"localhost:{port}", f"http://localhost:{port}") == 404
        assert status("POST", f"127.0.0.1:{port}", "http://evil.example.com") == 403
    finally:
        server.shutdown()
        server.server_close()


def _selftest():
    import tempfile
    azure = es.azure_storage  # the tests must never reach Azure
    es.azure_storage = lambda cfg: es.LocalStorage(cfg.get("dir") or tempfile.mkdtemp())
    ok = lambda job, raw: clean(job, raw)
    def bad(job, raw):
        try:
            clean(job, raw)
        except ValueError:
            return True
        return False
    assert bad("databricks", {"modules": "customer", "catalog": "a; DROP TABLE x"})
    assert bad("databricks", {"modules": "customer", "host": "evil.example.com"})
    assert bad("databricks", {"modules": "customer", "source": "https://x"})
    assert bad("databricks", {"modules": "nope"}) and bad("databricks", {"modules": " , "}) and bad("nope", {})
    assert bad("erp_sync", {"mode": "sync", "modules": " "}) and not bad("erp_sync", {"mode": "check", "modules": ""})
    assert bad("erp_sync", {"mode": "sync", "modules": "customer", "push_databricks": True, "host": "evil.example.com"})
    assert ok("erp_sync", {"mode": "sync", "modules": "customer", "push_databricks": True})["catalog"] == dl.SETTINGS["catalog"]
    assert "catalog" not in ok("erp_sync", {"mode": "sync", "modules": "customer", "push_databricks": False, "host": "evil.example.com"})  # not pushing: host unused
    assert bad("erp_sync", {"mode": "x"}) and bad("erp_sync", {"max_workers": -1}) and bad("erp_sync", {"max_workers": 0}) and bad("erp_sync", {"max_workers": 500}) and bad("erp_sync", {"delete_guard_pct": 0}) and bad("erp_sync", {"date_from": "bad"})
    assert ok("databricks", {"modules": "salesorder"})["only"] == "salesorder,salesorder_sdsdocdetail"
    assert ok("databricks", {"modules": "ALL"})["only"] == ""
    assert bad("erp_sync", {"tasks": 6, "max_workers": 2}) and bad("erp_sync", {"tasks": 0}) and bad("erp_sync", {"tasks": 11})
    assert ok("erp_sync", {"mode": "sync", "modules": "customer", "tasks": 5, "max_workers": 2})["tasks"] == 5
    assert ok("erp_sync", {"mode": "sync", "modules": "customer, customer", "tasks": 2})["modules"] == "customer"
    assert bad("erp_sync", {"mode": "sync", "modules": "nope", "tasks": 2}) and bad("erp_sync", {"mode": "sync", "modules": ",", "tasks": 2})
    assert not running()  # nothing started yet
    _stop_test()
    _parallel_test()
    _lock_test()
    _host_test()
    es.azure_storage = azure
    print("selftest OK")


if __name__ == "__main__":
    if sys.argv[1:] == ["selftest"]:
        sys.exit(_selftest())
    print("Open http://127.0.0.1:8765  (Ctrl+C to quit)")
    signal.signal(signal.SIGINT, signal.default_int_handler)  # not inherited as "ignored": Stop also ends a job still starting
    try:
        ThreadingHTTPServer(("127.0.0.1", 8765), H).serve_forever()
    except KeyboardInterrupt:
        # Mac: the jobs got the Ctrl+C too, so only start no more. Windows: their own process group did not get it.
        stop() if sys.platform == "win32" else RUN["stop"].set()
        RUN["done"].wait(30)
    