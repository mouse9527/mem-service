# -*- coding: utf-8 -*-
import datetime as dt
import json
import os
import subprocess
import sys

from conftest import ADMIN_KEY, CALLER, GW_DIR, INGEST_KEY, SCOPE, TOOLS_KEY, FakeMem0, PG, free_port, recreate_db


def test_health_and_metrics(stack):
    assert stack.call("GET", "/livez", key=None)[0] == 200
    assert stack.call("GET", "/health", key=None)[0] == 200
    st, body = stack.call("GET", "/metrics", key=None)
    assert st == 200
    assert "mem_gw_up 1" in body
    assert 'mem_gw_instance_up{mem_instance="default"} 1' in body
    assert stack.call("GET", "/health", key=None)[1]["instances"] == {"default": True}
    assert "mem_gw_outbox_oldest_pending_seconds" in body


def test_service_key_scopes(stack):
    assert stack.call("POST", "/v1/tools/memory_search", dict(SCOPE, query="x"), key=None)[0] == 401
    assert stack.call("POST", "/v1/tools/memory_search", dict(SCOPE, query="x"), key="wrong-key-123")[0] == 401
    # tools-only key: right scope, wrong subject
    st, r = stack.call("POST", "/v1/tools/memory_search", {"consumer": "tester", "subject": "other", "query": "x"},
                       key=TOOLS_KEY)
    assert st == 403, r
    # tools-only key cannot ingest or administer
    assert stack.call("POST", "/v1/ingest", dict(SCOPE, messages=[{"role": "user", "content": "hi"}]),
                      key=TOOLS_KEY)[0] == 403
    assert stack.call("GET", "/v1/admin/stats", key=TOOLS_KEY)[0] == 403
    # ingest key: only consumer tester
    st, _ = stack.call("POST", "/v1/ingest", {"consumer": "other", "subject": "s", "messages": [{"role": "user", "content": "x"}]},
                       key=INGEST_KEY)
    assert st == 403
    assert stack.call("POST", "/v1/tools/memory_search", dict(SCOPE, query="x"), key=TOOLS_KEY)[0] == 200


def test_add_update_history(stack):
    r = stack.tool("memory_add", text="她住在杭州西湖区", aspect="residence")
    assert r["state"] == "done", r
    old_id = r["id"]
    r = stack.tool("memory_update", id=old_id, new_text="她搬到了成都高新区", reason="changed")
    assert r["state"] == "done" and r["old_status"] == "superseded", r
    new_id = r["new_id"]

    cur = stack.tool("memory_search", query="她住在哪里 杭州 成都")["results"]
    ids = [m["id"] for m in cur]
    assert new_id in ids and old_id not in ids
    hist = stack.tool("memory_search", query="她住在哪里 杭州 成都", include_history=True)["results"]
    old = [m for m in hist if m["id"] == old_id][0]
    assert old["status"] == "superseded" and old["valid_to"] and old["superseded_by"] == new_id
    new = [m for m in hist if m["id"] == new_id][0]
    assert new["supersedes"] == old_id and new["status"] == "active"
    # updating it again is refused (already superseded)
    r = stack.tool("memory_update", id=old_id, new_text="x", reason="mistaken")
    assert "already superseded" in r["error"]
    # the old text was not rewritten
    row = [m for m in stack.memories() if m["id"] == old_id][0]
    assert row["payload"]["data"] == "她住在杭州西湖区"
    # events recorded
    ev = stack.gw_sql("SELECT event, memory_id FROM memory_event ORDER BY id")
    names = [e[0] for e in ev]
    assert names.count("added") >= 2 and "status_changed" in names


def test_tool_writes_are_delivered_inline_despite_busy_workers(stack):
    # the background workers poll every second; a tool write must still be delivered by the call itself
    states = [stack.tool("memory_add", text="并发认领测试 %d" % i)["state"] for i in range(15)]
    assert states == ["done"] * 15, states


def test_update_other_scope_is_hidden(stack):
    r = stack.tool("memory_add", text="只属于 subject-a 的记忆")
    st, res = stack.call("POST", "/v1/tools/memory_update", {"consumer": "tester", "subject": "subject-b", "id": r["id"],
                                                             "new_text": "x", "reason": "changed"})
    assert st == 200 and "not found" in res["error"]


def test_at_time_query(stack):
    r = stack.tool("memory_add", text="公司在上海办公", occurred_at="2025-01-01T10:00:00+08:00")
    r2 = stack.tool("memory_update", id=r["id"], new_text="公司搬到了苏州办公", reason="changed",
                    occurred_at="2025-06-01T10:00:00+08:00")
    assert r2["state"] == "done"
    at_march = stack.tool("memory_search", query="公司 办公 上海 苏州", at="2025-03-01T00:00:00+08:00")["results"]
    texts = [m["text"] for m in at_march]
    assert "公司在上海办公" in texts and "公司搬到了苏州办公" not in texts


def test_siblings_from_same_write(stack):
    st, r = stack.call("POST", "/v1/ingest", dict(SCOPE, messages=[{"role": "user", "content": "下个月有发布会||发布会在上海国际会议中心办"}],
                                                  occurred_at="2026-11-20T09:00:00+08:00"), key=INGEST_KEY)
    assert st == 202, r
    stack.wait_outbox(r["outbox_id"], "done")
    res = stack.tool("memory_search", query="下个月 发布会", top_k=1)["results"]
    assert len(res) == 1
    assert res[0]["related"] and "国际会议中心" in res[0]["related"][0]["text"]


def test_expiry_sweep(stack):
    yesterday = (dt.date.today() - dt.timedelta(days=2)).isoformat()
    r = stack.tool("memory_add", text="这周在出差", expires_on=yesterday)
    st, res = stack.call("POST", "/v1/admin/expire", {})
    assert st == 200 and res["expired"] >= 1
    row = [m for m in stack.memories() if m["id"] == r["id"]][0]
    assert row["payload"]["status"] == "superseded" and row["payload"]["status_reason"] == "expired"


def test_reconcile_removes_duplicate_attempts(stack):
    r = stack.tool("memory_add", text="重复落地测试")
    row = [m for m in stack.memories() if m["id"] == r["id"]][0]
    pl = dict(row["payload"])
    pl["attempt"] = pl["attempt"] + 1
    stack.fake.insert(pl.pop("data"), pl.pop("user_id"), pl.pop("agent_id"), pl)
    st, res = stack.call("POST", "/v1/admin/reconcile", {})
    assert st == 200 and res["deleted"] == 1, res
    left = [m for m in stack.memories() if m["payload"].get("outbox_id") == r["outbox_id"]]
    assert len(left) == 1 and left[0]["id"] == r["id"]


def test_export_import_roundtrip(stack, tmp_path):
    out = tmp_path / "export-1"
    env = dict(os.environ, PG_HOST=PG["host"], PG_PORT=str(PG["port"]), PG_USER=PG["user"], PG_PASSWORD=PG["password"],
               GW_DB=stack.gw_db, M0_DB=stack.m0_db, M0_TABLE="memories", PYTHONPATH=GW_DIR)
    p = subprocess.run([sys.executable, "-m", "mem_gw", "export", "--out", str(out), "--consumer", "tester",
                        "--subject", "subject-a"], env=env, cwd=GW_DIR, capture_output=True, text=True)
    assert p.returncode == 0, p.stderr
    manifest = json.loads((out / "manifest.json").read_text())
    src = [m for m in stack.memories() if m["payload"]["agent_id"] == "tester" and m["payload"]["user_id"] == "subject-a"]
    assert manifest["files"]["memories.jsonl"]["rows"] == len(src) > 0
    assert manifest["files"]["raw_messages.jsonl"]["rows"] >= 1

    recreate_db("m0_import")
    recreate_db("gw_import")
    dsn = "host=%(host)s port=%(port)s user=%(user)s password=%(password)s dbname=m0_import" % PG
    target = FakeMem0(dsn, "memories", free_port())
    try:
        # the import target is a separate instance: its own Mem0 and its own mem-gw database
        env2 = dict(env, M0_URL="http://127.0.0.1:%d" % target.port, GW_DB="gw_import", M0_DB="m0_import")
        p = subprocess.run([sys.executable, "-m", "mem_gw", "import", "--src", str(out)], env=env2, cwd=GW_DIR,
                           capture_output=True, text=True)
        assert p.returncode == 0, p.stderr
        p = subprocess.run([sys.executable, "-m", "mem_gw", "verify", "--src", str(out)], env=env2, cwd=GW_DIR,
                           capture_output=True, text=True)
        assert p.returncode == 0, p.stdout + p.stderr
        assert json.loads(p.stdout)["ok"] is True
        dst = target.rows()
        assert len(dst) == len(src)
        by_old = {m["payload"]["imported_from"]: m for m in dst}
        new_of = {old: m["id"] for old, m in by_old.items()}
        for m in src:
            d = by_old[m["id"]]["payload"]
            for k in ("data", "status", "valid_from", "valid_to", "created_at", "raw_ref", "writer"):
                assert d.get(k) == m["payload"].get(k), (k, d.get(k), m["payload"].get(k))
            if m["payload"].get("superseded_by"):
                assert d["superseded_by"] == new_of[m["payload"]["superseded_by"]]
    finally:
        target.httpd.shutdown()
