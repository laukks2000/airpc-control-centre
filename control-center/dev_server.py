"""Run the portal on this computer with a fake API, for development only.

    python3 dev_server.py              # http://127.0.0.1:8000, sign in with any username and password
    python3 dev_server.py --selftest

Serves site/ as it is (edit, then refresh). Data is made up, lives in memory and is gone on restart.
Nothing here talks to Azure, and it does not test the .NET backend or the SQL.
shortcut: operator role only and no save conflicts (409), add them when you need to test those screens.
"""
import json
import sys
from datetime import datetime, timedelta, timezone
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import urlsplit

PORT = 8000
SITE = Path(__file__).resolve().parent / "site"
GROUPS = ("customers", "staff", "connections", "pipelines")
NEW = {"staff": {"enabled": True}, "connections": {"enabled": True},
       "pipelines": {"approved": False, "connectionId": None}}
NO_RUNNER = {"error": "The Windows ERP runner is not connected."}


def ago(hours):
    return (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()


DATA = {
    "customers": [{"id": "1", "key": "test-tenant", "name": "Test tenant"}],
    "staff": [{"id": "2", "customerId": "1", "displayName": "Test Staff", "username": "qa-staff", "enabled": True}],
    "connections": [{"id": "3", "customerId": "1", "name": "Sample API", "baseUrl": "https://example.com/api",
                     "authType": "apiKey", "enabled": True}],
    "pipelines": [{"id": "4", "customerId": "1", "connectionId": "3", "name": "Sample sync",
                   "description": "Made-up pipeline", "approved": True}],
    "runs": [{"id": str(n), "pipelineId": "4", "customerId": "1", "status": status, "requestedAt": ago(hours),
              "startedAt": ago(hours), "finishedAt": ago(hours - 1), "actor": "qa-operator", "message": "Sample run"}
             for n, status, hours in ((5, "succeeded", 26), (6, "failed", 50))],
}
CONFIGS = {}
STATE = {"signed_in": False, "next_id": 100, "version": 0}


def default_config():
    return {"settings": {"mode": "check", "modules": "", "date_from": "", "date_to": "", "full_refresh": False},
            "modules": {"customer": "Master", "salesinvoice": "Sales"}, "version": None}


def snapshot():
    enabled = {c["id"]: c["enabled"] for c in DATA["connections"]}
    pipelines = [dict(p, connectionEnabled=enabled.get(p["connectionId"], True)) for p in DATA["pipelines"]]
    return dict(DATA, pipelines=pipelines)


def api(method, path, body):
    """Return (status, JSON value or None) for one /api/ request."""
    if (method, path) == ("POST", "/api/login"):
        STATE["signed_in"] = True
        return 204, None
    if (method, path) == ("POST", "/api/logout"):
        STATE["signed_in"] = False
        return 204, None
    if not STATE["signed_in"]:
        return 401, {"error": "Sign in to continue."}
    if (method, path) == ("GET", "/api/me"):
        return 200, {"role": "operator", "username": "qa-operator"}
    parts = path.split("/")[2:]  # ["workspace", group, id, action]
    if not parts or parts[0] != "workspace":
        return 404, {"error": "No such route."}
    parts = parts[1:]
    if method == "GET" and not parts:
        return 200, snapshot()
    if len(parts) == 3 and parts[0] == "pipelines":
        pid, action = parts[1], parts[2]
        if action == "config":
            config = CONFIGS.setdefault(pid, default_config())
            if method == "GET":
                return 200, dict(config, runnerConnected=False)
            STATE["version"] += 1
            config.update(settings=body.get("settings", {}), modules=body.get("modules", {}),
                          version="%016X" % STATE["version"])
            return 200, {"version": config["version"]}
        if method == "GET" and action == "log":
            return 200, {"lines": [], "next": 0, "running": False, "runnerConnected": False, "hasMore": False}
        if action in ("runs", "stop"):
            return 503, NO_RUNNER
    if method == "POST" and parts and parts[0] in GROUPS:
        group = parts[0]
        fields = {k: v for k, v in body.items() if k != "password"}
        if len(parts) == 1:
            STATE["next_id"] += 1
            row = dict(NEW.get(group, {}), **fields, id=str(STATE["next_id"]))
            DATA[group].append(row)
            return 201, {"id": row["id"]}
        for row in DATA[group]:
            if len(parts) == 3 and row["id"] == parts[1]:
                row.update(fields)
                return 204, None
    return 404, {"error": "No such record or route."}


class Handler(SimpleHTTPRequestHandler):
    def end_headers(self):
        self.send_header("Cache-Control", "no-store")  # so a refresh always shows your latest edit
        super().end_headers()

    def do_GET(self):
        if urlsplit(self.path).path.startswith("/api/"):
            self.answer("GET")
        else:
            super().do_GET()

    def do_POST(self):
        self.answer("POST")

    def answer(self, method):
        try:
            raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            body = json.loads(raw or b"{}")
            if not isinstance(body, dict):
                raise ValueError
        except ValueError:
            status, value = 400, {"error": "Send a valid JSON object."}
        else:
            status, value = api(method, urlsplit(self.path).path, body)
        out = b"" if value is None else json.dumps(value).encode()
        self.send_response(status)
        if out:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)


def server(port):
    return ThreadingHTTPServer(("127.0.0.1", port), partial(Handler, directory=str(SITE)))


def selftest():
    from urllib.error import HTTPError
    from urllib.request import ProxyHandler, Request, build_opener

    httpd = server(0)
    Thread(target=httpd.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % httpd.server_port
    opener = build_opener(ProxyHandler({}))

    def call(path, body=None):
        data = None if body is None else json.dumps(body).encode()
        try:
            with opener.open(Request(base + path, data=data), timeout=5) as r:
                return r.status, r.read()
        except HTTPError as e:
            return e.code, e.read()

    assert call("/")[0] == 200 and call("/data.js")[0] == 200
    assert call("/api/me")[0] == 401 and call("/api/workspace")[0] == 401
    assert call("/api/login", {"username": "a", "password": "b"})[0] == 204
    assert call("/api/me")[0] == 200
    assert call("/api/workspace/customers", {"key": "new", "name": "New"})[0] == 201
    assert call("/api/workspace/connections/3/status", {"enabled": False})[0] == 204
    data = json.loads(call("/api/workspace")[1])
    assert [c["name"] for c in data["customers"]] == ["Test tenant", "New"]
    assert data["pipelines"][0]["connectionEnabled"] is False
    assert all(isinstance(row["id"], str) for rows in data.values() for row in rows)
    path = "/api/workspace/pipelines/4/config"
    assert call(path, {"settings": {"mode": "sync"}, "modules": {}, "version": None})[0] == 200
    assert json.loads(call(path)[1])["settings"] == {"mode": "sync"}
    assert call("/api/workspace/pipelines/4/runs", {})[0] == 503
    httpd.shutdown()
    print("OK")


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
    else:
        print("Portal with fake data on http://127.0.0.1:%d  (Ctrl+C to stop)" % PORT)
        try:
            server(PORT).serve_forever()
        except KeyboardInterrupt:
            pass
