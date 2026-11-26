# -*- coding: utf-8 -*-
"""Test harness: a PostgreSQL service (CI), a fake Mem0 per stack, mem-gw as a real subprocess (`python -m mem_gw serve`).

Each stack gets its own databases, so stacks with different settings do not see each other's rows.
"""
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

import psycopg
import pytest

from fake_mem0 import FakeMem0

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GW_DIR = os.path.join(ROOT, "mem-gw")
PG = dict(host=os.environ.get("PGHOST", "127.0.0.1"), port=int(os.environ.get("PGPORT", "5432")),
          user=os.environ.get("PGUSER", "postgres"), password=os.environ.get("PGPASSWORD", "postgres"))

ADMIN_KEY = "test-admin-key-0123456789"
TOOLS_KEY = "test-tools-key-0123456789"
INGEST_KEY = "test-ingest-key-0123456789"
CALLER = "litellm-user-test"
SCOPE = {"consumer": "tester", "subject": "subject-a"}


def sha(k):
    import hashlib
    return hashlib.sha256(k.encode()).hexdigest()


SERVICE_KEYS = [
    {"name": "admin", "sha256": sha(ADMIN_KEY), "scopes": ["admin", "tools", "ingest"], "consumers": ["*"], "subjects": ["*"]},
    {"name": "tools-only", "sha256": sha(TOOLS_KEY), "scopes": ["tools"], "consumers": ["tester"], "subjects": ["subject-a"]},
    {"name": "ingest", "sha256": sha(INGEST_KEY), "scopes": ["ingest"], "consumers": ["tester"], "subjects": ["*"]},
]


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def recreate_db(name):
    with psycopg.connect(dbname="postgres", autocommit=True, **PG) as c:
        c.execute('DROP DATABASE IF EXISTS "%s" WITH (FORCE)' % name)
        c.execute('CREATE DATABASE "%s"' % name)


class Stack:
    def __init__(self, name, wait_ready=None, **env):
        """wait_ready: instance names to wait for (default: every instance mem-gw reports in /health)."""
        self.name = name
        self.gw_db, self.m0_db = "gw_" + name, "m0_" + name
        recreate_db(self.gw_db)
        recreate_db(self.m0_db)
        dsn = "host=%(host)s port=%(port)s user=%(user)s password=%(password)s dbname=" % PG + self.m0_db
        self.fake = FakeMem0(dsn, "memories", free_port())
        self.port = free_port()
        self.url = "http://127.0.0.1:%d" % self.port
        e = dict(os.environ)
        e.update({
            "PG_HOST": PG["host"], "PG_PORT": str(PG["port"]), "PG_USER": PG["user"], "PG_PASSWORD": PG["password"],
            "GW_DB": self.gw_db, "M0_DB": self.m0_db, "M0_TABLE": "memories",
            "M0_URL": "http://127.0.0.1:%d" % self.fake.port, "GW_PORT": str(self.port),
            "GW_WORKERS": "2", "GW_BACKOFF": "1,1", "GW_RETRY_WINDOW_S": "4", "GW_REDRIVE_EVERY_S": "3",
            "GW_TICK_S": "0.5", "GW_HOUSEKEEPING_EVERY_S": "3600", "GW_M0_TIMEOUT": "3", "GW_LEASE_S": "60",
            "GW_BINDINGS": json.dumps({CALLER: SCOPE}), "GW_SERVICE_KEYS": json.dumps(SERVICE_KEYS),
            "PYTHONPATH": GW_DIR, "PYTHONUNBUFFERED": "1",
        })
        e.update({k: str(v) for k, v in env.items()})
        self.log_path = os.path.join(os.environ.get("GW_TEST_LOGS", "/tmp"), "mem-gw-%s.log" % name)
        self.log = open(self.log_path, "w")
        self.proc = subprocess.Popen([sys.executable, "-m", "mem_gw", "serve"], cwd=GW_DIR, env=e,
                                     stdout=self.log, stderr=subprocess.STDOUT)
        for _ in range(100):
            try:
                urllib.request.urlopen(self.url + "/livez", timeout=1).read()
                break
            except Exception:
                if self.proc.poll() is not None:
                    raise RuntimeError("mem-gw exited: " + open(self.log_path).read())
                time.sleep(0.2)
        else:
            raise RuntimeError("mem-gw did not start: " + open(self.log_path).read())
        # instances become ready in the background (schema creation); wait for the ones the test needs
        for _ in range(150):
            st, h = self.call("GET", "/health", key=None)
            inst = h.get("instances", {}) if isinstance(h, dict) else {}
            names = wait_ready if wait_ready is not None else list(inst)
            if inst and all(inst.get(n) for n in names):
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("mem-gw instances not ready: %s\n%s" % (h, open(self.log_path).read()[-3000:]))

    # ------------------------------------------------------------------------------------------------ http helpers
    def call(self, method, path, body=None, key=ADMIN_KEY, headers=None):
        h = {"Content-Type": "application/json"}
        if key:
            h["Authorization"] = "Bearer " + key
        h.update(headers or {})
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.url + path, data=data, method=method, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                raw = r.read()
                ctype = r.headers.get("Content-Type", "")
                return r.status, (json.loads(raw) if raw and "json" in ctype else raw.decode())
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except ValueError:
                return e.code, raw.decode()

    def tool(self, name, key=ADMIN_KEY, **args):
        st, r = self.call("POST", "/v1/tools/" + name, dict(SCOPE, **args), key=key)
        assert st == 200, (st, r)
        return r

    def outbox(self, oid):
        st, r = self.call("POST", "/v1/admin/outbox", {"ids": [oid]})
        assert st == 200, r
        return r["rows"][0]

    def wait_outbox(self, oid, status, timeout=30):
        t0 = time.time()
        while time.time() - t0 < timeout:
            row = self.outbox(oid)
            if row["status"] == status:
                return row
            time.sleep(0.3)
        raise AssertionError("outbox %s stayed %s (wanted %s); log:\n%s" % (oid, row, status, open(self.log_path).read()[-3000:]))

    def memories(self):
        return self.fake.rows()

    def gw_sql(self, sql, params=()):
        with psycopg.connect(dbname=self.gw_db, autocommit=True, **PG) as c:
            cur = c.execute(sql, params)
            return cur.fetchall() if cur.description else cur.rowcount

    def stop(self, sig=signal.SIGTERM, timeout=40):
        if self.proc.poll() is None:
            self.proc.send_signal(sig)
            try:
                self.proc.wait(timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.fake.httpd.shutdown()
        self.log.close()
        return self.proc.returncode


@pytest.fixture(scope="module")
def stack(request):
    s = Stack(request.module.__name__.replace("test_", "").replace(".", "_"))
    yield s
    s.stop()


@pytest.fixture
def make_stack():
    made = []

    def f(name, **env):
        s = Stack(name, **env)
        made.append(s)
        return s
    yield f
    for s in made:
        s.stop()
