# -*- coding: utf-8 -*-
"""Several physically separate instances behind one mem-gw (M-298): routing by binding / request, isolation of data
and of failures, and moving one subject out of an instance into an empty one (export -> import -> verify)."""
import json
import os
import subprocess
import sys
import time

import psycopg
import pytest

from conftest import (ADMIN_KEY, CALLER, GW_DIR, INGEST_KEY, PG, SCOPE, SERVICE_KEYS, FakeMem0, Stack, free_port,
                      recreate_db, sha)

CALLER_B = "litellm-user-b"
CALLER_NOINST = "litellm-user-no-instance"
A_ONLY_KEY = "test-a-only-key-0123456789"
KEYS = SERVICE_KEYS + [{"name": "a-only", "sha256": sha(A_ONLY_KEY), "scopes": ["tools"], "instances": ["a"],
                        "consumers": ["*"], "subjects": ["*"]}]
MCP_HDR = {"Accept": "application/json, text/event-stream"}


def dsn(db):
    return "host=%(host)s port=%(port)s user=%(user)s password=%(password)s dbname=" % PG + db


class Inst:
    """One instance's own stores: a mem-gw database and a fake Mem0 with its own vector database."""

    def __init__(self, name, gw_db=None):
        self.name = name
        self.gw_db, self.m0_db = gw_db or "gw_i_" + name, "m0_i_" + name
        if gw_db is None:
            recreate_db(self.gw_db)
        recreate_db(self.m0_db)
        self.fake = FakeMem0(dsn(self.m0_db), "memories", free_port())

    def cfg(self):
        return {"m0_url": "http://127.0.0.1:%d" % self.fake.port, "m0_db": self.m0_db, "m0_table": "memories",
                "gw_db": self.gw_db, "pg_host": PG["host"], "pg_port": PG["port"], "pg_user": PG["user"],
                "pg_password": PG["password"], "workers": 2}

    def gw_sql(self, sql, params=()):
        with psycopg.connect(dbname=self.gw_db, autocommit=True, **PG) as c:
            cur = c.execute(sql, params)
            return cur.fetchall() if cur.description else cur.rowcount

    def close(self):
        self.fake.httpd.shutdown()


def start(name, insts, bindings, wait_ready=None):
    return Stack(name, wait_ready=wait_ready, GW_INSTANCES=json.dumps({i.name: i.cfg() for i in insts}),
                 GW_BINDINGS=json.dumps(bindings), GW_SERVICE_KEYS=json.dumps(KEYS))


@pytest.fixture(scope="module")
def multi():
    a, b = Inst("a"), Inst("b")
    s = start("multi", [a, b], {CALLER: dict(SCOPE, instance="a"), CALLER_B: dict(SCOPE, instance="b"),
                                CALLER_NOINST: dict(SCOPE)})
    yield s, a, b
    s.stop()
    a.close()
    b.close()


def tool(s, inst, name, key=ADMIN_KEY, **args):
    st, r = s.call("POST", "/v1/tools/" + name, dict(SCOPE, instance=inst, **args), key=key)
    assert st == 200, (st, r)
    return r


def wait_done(s, inst, oid, timeout=30):
    t0 = time.time()
    while time.time() - t0 < timeout:
        st, r = s.call("POST", "/v1/admin/outbox", {"instance": inst, "ids": [oid]})
        assert st == 200, r
        if r["rows"][0]["status"] == "done":
            return r["rows"][0]
        time.sleep(0.2)
    raise AssertionError("outbox %s/%s not done: %s" % (inst, oid, r))


def mcp_call(s, caller, name, args):
    hdr = dict(MCP_HDR, **{"x-mcp-router-caller": caller, "x-mem-consumer": SCOPE["consumer"],
                           "x-mem-subject": SCOPE["subject"]})
    msg = {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": name, "arguments": args}}
    st, r = s.call("POST", "/mcp", msg, key=None, headers=hdr)
    if st != 200:
        return st, r
    return st, json.loads(r["result"]["content"][0]["text"])


def test_rest_routing_and_data_isolation(multi):
    s, a, b = multi
    r = tool(s, "a", "memory_add", text="只在实例 a 的记忆：她喜欢爬山")
    assert r["state"] == "done", r
    assert [m["payload"]["data"] for m in a.fake.rows()] == ["只在实例 a 的记忆：她喜欢爬山"]
    assert b.fake.rows() == []
    # the same consumer / subject in instance b sees nothing of a
    assert tool(s, "b", "memory_search", query="爬山")["results"] == []
    assert any(m["id"] == r["id"] for m in tool(s, "a", "memory_search", query="爬山")["results"])
    # an id from a cannot be updated through b
    assert "not found" in tool(s, "b", "memory_update", id=r["id"], new_text="x", reason="changed")["error"]
    # system writes: raw text lands only in the instance's own database
    st, ing = s.call("POST", "/v1/ingest", dict(SCOPE, instance="b", messages=[{"role": "user", "content": "b 的原话"}]),
                     key=INGEST_KEY)
    assert st == 202, ing
    wait_done(s, "b", ing["outbox_id"])
    assert b.gw_sql("SELECT content FROM raw_message") == [("b 的原话",)]
    assert a.gw_sql("SELECT count(*) FROM raw_message") == [(0,)]


def test_instance_is_required_and_checked(multi):
    s, a, b = multi
    st, r = s.call("POST", "/v1/tools/memory_search", dict(SCOPE, query="x"))
    assert st == 400 and "instance is required" in r["error"]
    st, r = s.call("POST", "/v1/tools/memory_search", dict(SCOPE, instance="nope", query="x"))
    assert st == 400 and "unknown instance" in r["error"]
    # a key limited to instance a
    assert s.call("POST", "/v1/tools/memory_search", dict(SCOPE, instance="b", query="x"), key=A_ONLY_KEY)[0] == 403
    assert s.call("POST", "/v1/tools/memory_search", dict(SCOPE, instance="a", query="x"), key=A_ONLY_KEY)[0] == 200
    assert s.call("GET", "/v1/admin/stats", key=ADMIN_KEY)[0] == 400
    st, r = s.call("GET", "/v1/admin/stats?instance=b", key=ADMIN_KEY)
    assert st == 200 and r["instance"] == "b"


def test_mcp_routes_by_binding(multi):
    s, a, b = multi
    st, r = mcp_call(s, CALLER, "memory_add", {"text": "经 MCP 写入实例 a"})
    assert st == 200 and r["state"] == "done", r
    st, r = mcp_call(s, CALLER_B, "memory_add", {"text": "经 MCP 写入实例 b"})
    assert st == 200 and r["state"] == "done", r
    assert "经 MCP 写入实例 a" in [m["payload"]["data"] for m in a.fake.rows()]
    assert "经 MCP 写入实例 b" not in [m["payload"]["data"] for m in a.fake.rows()]
    assert "经 MCP 写入实例 b" in [m["payload"]["data"] for m in b.fake.rows()]
    st, r = mcp_call(s, CALLER_B, "memory_search", {"query": "经 MCP 写入实例"})
    assert [m["text"] for m in r["results"]] == ["经 MCP 写入实例 b"]
    # with several instances a binding must name one
    st, r = mcp_call(s, CALLER_NOINST, "memory_search", {"query": "x"})
    assert st == 403


def test_a_hanging_mem0_does_not_slow_the_other_instance(multi):
    s, a, b = multi
    a.fake.set_fault("hang", hang_s=2)  # Mem0 timeout is 3 s in tests: every call to a takes ~2 s and fails
    try:
        for i in range(4):  # different subjects, so both of a's workers are busy at once
            st, _ = s.call("POST", "/v1/ingest", {"instance": "a", "consumer": "tester", "subject": "busy-%d" % i,
                                                   "messages": [{"role": "user", "content": "忙 %d" % i}]}, key=INGEST_KEY)
            assert st == 202
        time.sleep(1)
        t0 = time.time()
        r = tool(s, "b", "memory_add", text="a 卡住时写 b")
        assert r["state"] == "done" and time.time() - t0 < 1.5, (r, time.time() - t0)
        st, metrics = s.call("GET", "/metrics", key=None)
        assert 'mem_gw_instance_up{mem_instance="a"} 1' in metrics
        assert 'mem_gw_instance_up{mem_instance="b"} 1' in metrics
    finally:
        a.fake.set_fault("pass")


def test_an_unreachable_instance_database_affects_only_that_instance(tmp_path):
    a = Inst("ok")
    down = Inst("down", gw_db="gw_i_does_not_exist")
    s = start("dbdown", [a, down], {CALLER: dict(SCOPE, instance="ok")}, wait_ready=["ok"])
    try:
        st, h = s.call("GET", "/health", key=None)
        assert st == 200 and h["instances"] == {"ok": True, "down": False}
        st, metrics = s.call("GET", "/metrics", key=None)
        assert 'mem_gw_instance_up{mem_instance="down"} 0' in metrics
        assert 'mem_gw_instance_up{mem_instance="ok"} 1' in metrics
        assert "mem_gw_up 0" in metrics
        st, r = s.call("POST", "/v1/tools/memory_add", dict(SCOPE, instance="down", text="x"))
        assert st == 503 and "not available" in r["error"]
        assert tool(s, "ok", "memory_add", text="另一个实例照常写")["state"] == "done"
        assert s.proc.poll() is None
    finally:
        s.stop()
        a.close()
        down.close()


def cli(env, *args):
    return subprocess.run([sys.executable, "-m", "mem_gw"] + list(args), env=env, cwd=GW_DIR, capture_output=True,
                          text=True)


def test_move_one_subject_out(multi, tmp_path):
    """Export one subject of instance a, import it into an empty instance, verify everything is equal and nothing of
    the other subject came along (the M-298 acceptance drill, on fakes)."""
    s, a, b = multi
    me = dict(SCOPE, subject="dad")
    other = dict(SCOPE, subject="mom")

    def t(scope, name, **args):
        st, r = s.call("POST", "/v1/tools/" + name, dict(scope, instance="a", **args))
        assert st == 200, (st, r)
        return r
    keep = t(me, "memory_add", text="爸爸住在杭州", aspect="residence")
    t(me, "memory_update", id=keep["id"], new_text="爸爸搬到了成都", reason="changed")
    wrong = t(me, "memory_add", text="爸爸生日是 3 月 1 日")
    t(me, "memory_update", id=wrong["id"], new_text="爸爸生日是 3 月 10 日", reason="mistaken")
    t(me, "memory_add", text="爸爸这周在出差", expires_on="2031-01-01")
    for scope, text in ((me, "爸爸说周末去钓鱼"), (other, "妈妈说周末要加班")):
        st, r = s.call("POST", "/v1/ingest", dict(scope, instance="a", messages=[{"role": "user", "content": text}]),
                       key=INGEST_KEY)
        assert st == 202
        wait_done(s, "a", r["outbox_id"])
    t(other, "memory_add", text="妈妈喜欢养花")

    drill = Inst("drill")
    insts = {"a": a.cfg(), "drill": drill.cfg()}
    env = dict(os.environ, GW_INSTANCES=json.dumps(insts), PYTHONPATH=GW_DIR)
    out = tmp_path / "export-dad"
    try:
        p = cli(env, "export", "--instance", "a", "--out", str(out), "--consumer", "tester", "--subject", "dad")
        assert p.returncode == 0, p.stderr
        man = json.loads((out / "manifest.json").read_text())
        # residence (superseded) + new residence, birthday (retracted) + corrected, trip (expires), one extracted
        assert man["instance"] == "a" and man["files"]["memories.jsonl"]["rows"] == 6
        assert "妈妈" not in "".join(f.read_text() for f in out.glob("*.jsonl"))

        p = cli(env, "import", "--instance", "drill", "--src", str(out))
        assert p.returncode == 0, p.stderr
        assert json.loads(p.stdout)["memories"] == 6
        p = cli(env, "verify", "--instance", "drill", "--src", str(out))
        assert p.returncode == 0, p.stdout + p.stderr
        rep = json.loads(p.stdout)
        assert rep["ok"] and rep["foreign_memories"] == 0 and rep["export_out_of_scope"] == 0
        assert rep["memories"]["by_status_instance"] == rep["memories"]["by_status_export"] == \
            {"active": 4, "retracted": 1, "superseded": 1}
        assert rep["raw_messages"]["export"] == rep["raw_messages"]["instance"] == 1
        assert {r["payload"]["user_id"] for r in drill.fake.rows()} == {"dad"}
        assert drill.gw_sql("SELECT DISTINCT subject FROM raw_message") == [("dad",)]

        # importing twice is refused; any difference is reported
        assert cli(env, "import", "--instance", "drill", "--src", str(out)).returncode != 0
        with drill.fake.conn() as c:
            c.execute("UPDATE memories SET payload = jsonb_set(payload, '{status}', '\"active\"') "
                      "WHERE payload->>'status' = 'superseded'")
        p = cli(env, "verify", "--instance", "drill", "--src", str(out))
        assert p.returncode == 1 and "status" in p.stdout
    finally:
        drill.close()
