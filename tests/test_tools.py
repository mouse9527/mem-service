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
    # written with an expires_on already in the past: valid_to is clamped, never before valid_from (M-515)
    assert row["payload"]["valid_to_ts"] >= row["payload"]["valid_from_ts"]
    assert row["payload"]["valid_to"] == row["payload"]["valid_from"]


def _at_ids(stack, query, at):
    return {m["id"] for m in stack.tool("memory_search", query=query, at=at, top_k=50)["results"]}


def test_expiry_is_valid_through_the_whole_day(stack):
    """M-515: expires_on=D means valid through D (Asia/Shanghai); the sweep writes valid_to = D+1 00:00 +08:00."""
    q = "当天写入当天到期标记甲"
    r = stack.tool("memory_add", text=q, expires_on="2025-07-10", occurred_at="2025-07-10T15:32:00+08:00")
    st, res = stack.call("POST", "/v1/admin/expire", {})
    assert st == 200 and res["expired"] >= 1
    pl = [m for m in stack.memories() if m["id"] == r["id"]][0]["payload"]
    assert pl["status"] == "superseded" and pl["status_reason"] == "expired"
    assert pl["valid_to"] == "2025-07-11T00:00:00+08:00"
    assert pl["valid_to_ts"] == int(dt.datetime(2025, 7, 11, tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp())
    assert pl["valid_to_ts"] > pl["valid_from_ts"]
    # `at` on the expiry day itself still finds it; from the next day's 00:00 (+08:00) on it does not
    assert r["id"] in _at_ids(stack, q, "2025-07-10T15:40:00+08:00")
    assert r["id"] in _at_ids(stack, q, "2025-07-10T23:59:59+08:00")
    assert r["id"] not in _at_ids(stack, q, "2025-07-11T00:00:00+08:00")
    # the same instants given in UTC (another time zone) give the same answers
    assert r["id"] in _at_ids(stack, q, "2025-07-10T15:59:59Z")
    assert r["id"] not in _at_ids(stack, q, "2025-07-10T16:00:00Z")
    # before it was written it is not found either
    assert r["id"] not in _at_ids(stack, q, "2025-07-10T15:00:00+08:00")


def test_at_query_before_the_sweep_ran(stack):
    """An expired memory the sweep has not reached yet (still `active`) is judged by its expires_on, not as valid."""
    q = "还没被清扫的到期标记乙"
    r = stack.tool("memory_add", text=q, expires_on="2025-08-10", occurred_at="2025-08-10T10:00:00+08:00")
    pl = [m for m in stack.memories() if m["id"] == r["id"]][0]["payload"]
    assert pl["status"] == "active"  # housekeeping runs every 3600 s in the tests; nothing swept it
    assert r["id"] in _at_ids(stack, q, "2025-08-10T23:59:59+08:00")
    assert r["id"] not in _at_ids(stack, q, "2025-08-11T00:00:00+08:00")
    assert r["id"] not in _at_ids(stack, q, "2025-08-10T16:00:00Z")


def test_at_query_update_after_expiry_before_the_sweep(stack):
    """Expired at 00:00, updated at 00:05 before the sweep reached it: valid_to is 00:05, but at 00:03 it was already
    invalid. `at` must honour both ends (review of M-515)."""
    q = "到期后才改口的标记丙"
    r = stack.tool("memory_add", text=q, expires_on="2025-09-10", occurred_at="2025-09-10T10:00:00+08:00")
    r2 = stack.tool("memory_update", id=r["id"], new_text="改口后的新说法丁", reason="changed",
                    occurred_at="2025-09-11T00:05:00+08:00")
    assert r2["state"] == "done", r2
    pl = [m for m in stack.memories() if m["id"] == r["id"]][0]["payload"]
    assert pl["status"] == "superseded" and pl["valid_to"] == "2025-09-11T00:05:00+08:00"
    assert r["id"] in _at_ids(stack, q, "2025-09-10T23:59:59+08:00")
    assert r["id"] not in _at_ids(stack, q, "2025-09-11T00:00:00+08:00")
    assert r["id"] not in _at_ids(stack, q, "2025-09-11T00:03:00+08:00")
    assert r["id"] not in _at_ids(stack, q, "2025-09-10T16:03:00Z")
    # and the ordinary case still holds: updated before expiry -> valid_to (the update) is the end
    q2 = "到期前就改口的标记戊"
    r3 = stack.tool("memory_add", text=q2, expires_on="2025-10-20", occurred_at="2025-10-01T10:00:00+08:00")
    assert stack.tool("memory_update", id=r3["id"], new_text="提前改口的新说法己", reason="changed",
                      occurred_at="2025-10-05T10:00:00+08:00")["state"] == "done"
    assert r3["id"] in _at_ids(stack, q2, "2025-10-05T09:59:59+08:00")
    assert r3["id"] not in _at_ids(stack, q2, "2025-10-05T10:00:00+08:00")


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
