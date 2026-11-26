# -*- coding: utf-8 -*-
"""How the conversation time reaches Mem0 (GW_OBS_DATE_MODE)."""
import json
import urllib.request

import pytest

from conftest import INGEST_KEY, SCOPE


def recorded(s):
    with urllib.request.urlopen("http://127.0.0.1:%d/__requests" % s.fake.port) as r:
        return json.loads(r.read())


@pytest.mark.parametrize("mode", ["prefix", "prompt", "both"])
def test_obs_date_mode(make_stack, mode):
    s = make_stack("obs_" + mode, GW_OBS_DATE_MODE=mode)
    st, r = s.call("POST", "/v1/ingest", dict(SCOPE, messages=[{"role": "user", "content": "我昨天去看了牙医"},
                                                               {"role": "assistant", "content": "牙还疼吗"}],
                                                occurred_at="2025-03-01T20:15:00+08:00", source="test"),
                   key=INGEST_KEY)
    assert st == 202
    s.wait_outbox(r["outbox_id"], "done")
    body = [b for b in recorded(s) if b.get("infer") is not False][-1]
    has_prefix = body["messages"][0]["content"].startswith("[对话时间 2025-03-01 20:15] ")
    has_prompt = "2025-03-01 20:15" in (body.get("prompt") or "")
    assert (has_prefix, has_prompt) == {"prefix": (True, False), "prompt": (False, True), "both": (True, True)}[mode]
    md = body["metadata"]
    assert md["created_at"].startswith("2025-03-01T20:15:00") and md["valid_from"] == md["created_at"]
    assert md["status"] == "active" and md["raw_ref"].startswith("raw:")
    raws = s.gw_sql("SELECT role, content FROM raw_message ORDER BY id")
    assert raws == [("user", "我昨天去看了牙医"), ("assistant", "牙还疼吗")]


LANG = "Output language only: write each memory in the same language as the user's new messages."


@pytest.mark.parametrize("mode", ["prefix", "prompt"])
def test_extract_instructions_are_sent_on_system_writes(make_stack, mode):
    s = make_stack("instr_" + mode, GW_OBS_DATE_MODE=mode, GW_EXTRACT_INSTRUCTIONS=LANG)
    st, r = s.call("POST", "/v1/ingest", dict(SCOPE, messages=[{"role": "user", "content": "I adopted a beagle named Max"}],
                                                occurred_at="2025-03-01T20:15:00+08:00"), key=INGEST_KEY)
    assert st == 202
    s.wait_outbox(r["outbox_id"], "done")
    body = [b for b in recorded(s) if b.get("infer") is not False][-1]
    assert body["prompt"].endswith(LANG)
    # prompt mode keeps the observation date in front of the instructions; prefix mode keeps it in the messages
    assert ("2025-03-01 20:15" in body["prompt"]) == (mode == "prompt")
    assert body["messages"][0]["content"].startswith("[对话时间 2025-03-01 20:15] ") == (mode == "prefix")
    # memory_add / memory_update (infer=false) never carry extraction instructions
    s.tool("memory_add", text="a direct memory")
    direct = [b for b in recorded(s) if b.get("infer") is False][-1]
    assert "prompt" not in direct
