# -*- coding: utf-8 -*-
import signal
import threading
import time

from conftest import INGEST_KEY, SCOPE


def test_retry_then_dead_then_auto_redrive(make_stack):
    s = make_stack("redrive")
    s.fake.set_fault("500")
    r = s.tool("memory_add", text="故障期间写入的记忆")
    assert r["state"] == "pending", r
    oid = r["outbox_id"]
    dead = s.wait_outbox(oid, "dead", timeout=30)  # retry window 4 s in tests
    assert dead["retryable"] is True and dead["first_dead_at"]
    st, metrics = s.call("GET", "/metrics", key=None)
    assert 'mem_gw_outbox{kind="add",mem_instance="default",status="dead"} 1' in metrics
    s.fake.set_fault("pass")
    done = s.wait_outbox(oid, "done", timeout=30)  # re-driven automatically (every 3 s in tests)
    assert done["redrives"] >= 1
    rows = [m for m in s.memories() if m["payload"].get("outbox_id") == oid]
    assert len(rows) == 1
    ev = [e[0] for e in s.gw_sql("SELECT event FROM memory_event WHERE outbox_id = %s ORDER BY id", (oid,))]
    assert ev[0] == "dead" and "redriven" in ev and ev[-1] == "added"


def test_permanent_error_is_not_redriven(make_stack):
    s = make_stack("permanent")
    r = s.tool("memory_add", text="x")
    # a 4xx from Mem0: make the target of an update disappear
    s.fake.set_fault("500")
    u = s.tool("memory_update", id=r["id"], new_text="y", reason="changed")
    assert u["state"] == "pending"
    with s.fake.conn() as c:
        c.execute("DELETE FROM memories WHERE id::text = %s", (r["id"],))
    s.fake.set_fault("pass")
    dead = s.wait_outbox(u["outbox_id"], "dead", timeout=30)
    assert dead["retryable"] is False
    time.sleep(4)
    assert s.outbox(u["outbox_id"])["status"] == "dead"
    st, metrics = s.call("GET", "/metrics", key=None)
    assert 'mem_gw_dead_unrecoverable{mem_instance="default"} 1' in metrics


def test_landed_but_response_lost_is_not_duplicated(stack):
    stack.fake.set_fault("land_then_500", count=1)
    r = stack.tool("memory_add", text="写进去了但响应丢了")
    row = stack.wait_outbox(r["outbox_id"], "done")
    assert row["progress"].get("landed_before") is True
    rows = [m for m in stack.memories() if m["payload"].get("outbox_id") == r["outbox_id"]]
    assert len(rows) == 1


def test_read_your_writes_when_store_down(stack):
    stack.fake.set_fault("500")
    try:
        r = stack.tool("memory_add", text="她下周三要去体检")
        assert r["state"] == "pending"
        res = stack.tool("memory_search", query="体检")
        assert res["results"] == [] and "warning" in res
        assert any(p["outbox_id"] == r["outbox_id"] and p["text"] == "她下周三要去体检" for p in res["pending"])
    finally:
        stack.fake.set_fault("pass")
    stack.wait_outbox(r["outbox_id"], "done", timeout=30)
    res = stack.tool("memory_search", query="体检")
    assert "pending" not in res and any(m["text"] == "她下周三要去体检" for m in res["results"])


def test_read_your_writes_when_only_writes_fail(stack):
    base = stack.tool("memory_add", text="她喜欢喝美式咖啡")
    stack.fake.set_fault("add_500")
    try:
        u = stack.tool("memory_update", id=base["id"], new_text="她改喝拿铁了", reason="changed")
        assert u["state"] == "pending"
        res = stack.tool("memory_search", query="咖啡 美式 拿铁")
        hit = [m for m in res["results"] if m["id"] == base["id"]][0]
        assert hit["pending_change"]["reason"] == "changed"
        assert any(p.get("replaces") == base["id"] for p in res["pending"])
    finally:
        stack.fake.set_fault("pass")
    stack.wait_outbox(u["outbox_id"], "done", timeout=30)


def test_second_update_of_same_memory_is_a_conflict(stack):
    base = stack.tool("memory_add", text="他在杭州工作")
    stack.fake.set_fault("add_500")
    u1 = stack.tool("memory_update", id=base["id"], new_text="他调去南京工作了", reason="changed")
    u2 = stack.tool("memory_update", id=base["id"], new_text="他其实一直在宁波工作", reason="mistaken")
    assert u1["state"] == "pending" and u2["state"] == "queued", (u1, u2)
    assert stack.outbox(u2["outbox_id"])["status"] == "pending"
    stack.fake.set_fault("pass")
    stack.wait_outbox(u1["outbox_id"], "done", timeout=30)
    c = stack.wait_outbox(u2["outbox_id"], "conflict", timeout=30)
    assert "already superseded" in c["last_error"]
    cur = [m["text"] for m in stack.tool("memory_search", query="他 工作 杭州 南京 宁波")["results"]]
    assert "他调去南京工作了" in cur and "他其实一直在宁波工作" not in cur and "他在杭州工作" not in cur


def test_subject_order_is_kept(stack):
    stack.fake.set_fault("add_500")
    ids = [stack.tool("memory_add", text="顺序 %d" % i)["outbox_id"] for i in range(3)]
    stack.fake.set_fault("pass")
    rows = [stack.wait_outbox(i, "done", timeout=30) for i in ids]
    assert rows[0]["done_at"] <= rows[1]["done_at"] <= rows[2]["done_at"]


def test_sigterm_releases_leases(make_stack):
    s = make_stack("sigterm")
    s.fake.set_fault("hang", hang_s=2)  # mem-gw's Mem0 timeout is 3 s: each attempt takes ~2 s and fails
    st, r = s.call("POST", "/v1/ingest", dict(SCOPE, messages=[{"role": "user", "content": "关机测试"}]), key=INGEST_KEY)
    assert st == 202
    time.sleep(1.5)  # a worker is now inside the hanging call
    t0 = time.time()
    rc = s.stop(signal.SIGTERM, timeout=40)
    assert rc == 0 and time.time() - t0 < 30
    rows = s.gw_sql("SELECT status, lease_owner FROM outbox WHERE id = %s", (r["outbox_id"],))
    assert rows[0][0] in ("pending", "done") and rows[0][1] is None
    assert "released leases" in open(s.log_path).read()
