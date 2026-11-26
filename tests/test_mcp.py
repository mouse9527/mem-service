# -*- coding: utf-8 -*-
"""MCP over Streamable HTTP, driven by the official `mcp` Python client (the same library family LiteLLM uses)."""
import asyncio
import json

from mcp import ClientSession

try:  # mcp 1.x name (deprecated in later releases)
    from mcp.client.streamable_http import streamablehttp_client as _client

    def open_client(url, headers):
        return _client(url, headers=headers)
except ImportError:  # pragma: no cover
    import httpx
    from mcp.client.streamable_http import streamable_http_client as _client2

    def open_client(url, headers):
        return _client2(url, http_client=httpx.AsyncClient(headers=headers))

from conftest import CALLER, SCOPE

IDENT = {"x-mcp-router-caller": CALLER, "x-mem-consumer": SCOPE["consumer"], "x-mem-subject": SCOPE["subject"]}


def run(coro):
    return asyncio.run(coro)


async def _session(url, headers, fn):
    async with open_client(url + "/mcp", headers) as streams:
        read, write = streams[0], streams[1]
        async with ClientSession(read, write) as session:
            init = await session.initialize()
            return await fn(session, init)


def payload(result):
    assert result.content and result.content[0].type == "text"
    return json.loads(result.content[0].text)


def test_tools_over_mcp(stack):
    async def fn(session, init):
        assert init.serverInfo.name == "mem-gw"
        tools = await session.list_tools()
        names = sorted(t.name for t in tools.tools)
        assert names == ["memory_add", "memory_search", "memory_update"]
        for t in tools.tools:  # scope is never a tool argument
            assert "consumer" not in t.inputSchema["properties"] and "subject" not in t.inputSchema["properties"]
        add = payload(await session.call_tool("memory_add", {"text": "她最喜欢的颜色是蓝色"}))
        assert add["state"] == "done"
        upd = payload(await session.call_tool("memory_update", {"id": add["id"], "new_text": "她最喜欢的颜色其实是绿色",
                                                                "reason": "mistaken"}))
        assert upd["old_status"] == "retracted"
        res = payload(await session.call_tool("memory_search", {"query": "最喜欢的颜色"}))
        texts = [m["text"] for m in res["results"]]
        assert "她最喜欢的颜色其实是绿色" in texts and "她最喜欢的颜色是蓝色" not in texts
        bad = await session.call_tool("memory_update", {"id": add["id"], "new_text": "x", "reason": "nope"})
        assert bad.isError
        return True
    assert run(_session(stack.url, IDENT, fn))
    # writer = the consumer (the calling agent)
    row = [m for m in stack.memories() if m["payload"]["data"] == "她最喜欢的颜色其实是绿色"][0]
    assert row["payload"]["writer"] == "tester" and row["payload"]["user_id"] == "subject-a"


INIT = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}}
HDR = {"Accept": "application/json, text/event-stream"}


def test_mcp_identity_is_required(stack):
    init, hdr = INIT, HDR
    assert stack.call("POST", "/mcp", init, key=None, headers=hdr)[0] == 401
    # no caller at all: still refused even without scope headers (discovery needs a verified caller)
    no_caller = {k: v for k, v in IDENT.items() if k != "x-mcp-router-caller"}
    assert stack.call("POST", "/mcp", init, key=None, headers=dict(hdr, **no_caller))[0] == 401
    # one scope header without the other
    half = {k: v for k, v in IDENT.items() if k != "x-mem-subject"}
    assert stack.call("POST", "/mcp", init, key=None, headers=dict(hdr, **half))[0] == 401
    wrong = dict(IDENT, **{"x-mem-subject": "someone-else"})
    assert stack.call("POST", "/mcp", init, key=None, headers=dict(hdr, **wrong))[0] == 403
    unknown = dict(IDENT, **{"x-mcp-router-caller": "not-bound"})
    assert stack.call("POST", "/mcp", init, key=None, headers=dict(hdr, **unknown))[0] == 403
    st, r = stack.call("POST", "/mcp", init, key=None, headers=dict(hdr, **IDENT))
    assert st == 200 and r["result"]["protocolVersion"] == "2025-06-18"


def _counts(stack):
    return (stack.gw_sql("SELECT count(*) FROM outbox")[0][0], stack.gw_sql("SELECT count(*) FROM raw_message")[0][0],
            len(stack.memories()))


def test_unbound_caller_lists_but_cannot_call(stack):
    """M-299: a verified caller without a scope (router discovery route) sees the tools; calls are refused and touch
    no data. Holds for an unknown caller and for a bound caller that arrives without its scope."""
    before = _counts(stack)
    for caller in ("not-bound", CALLER):
        disc = {"x-mcp-router-caller": caller}

        async def fn(session, init):
            assert init.serverInfo.name == "mem-gw" and "NOT enabled" in (init.instructions or "")
            names = sorted(t.name for t in (await session.list_tools()).tools)
            assert names == ["memory_add", "memory_search", "memory_update"]
            for tool, args in (("memory_search", {"query": "颜色"}), ("memory_add", {"text": "不该写进去"}),
                               ("memory_update", {"id": "x", "new_text": "y", "reason": "changed"})):
                res = await session.call_tool(tool, args)
                assert res.isError
                body = payload(res)
                assert body["code"] == "not_enabled" and "未对当前身份开通" in body["error"]
            return True
        assert run(_session(stack.url, disc, fn))
        # raw JSON-RPC, single and batched
        st, r = stack.call("POST", "/mcp", {"jsonrpc": "2.0", "id": 7, "method": "ping"}, key=None,
                           headers=dict(HDR, **disc))
        assert st == 200 and r["result"] == {}
        batch = [{"jsonrpc": "2.0", "id": 8, "method": "tools/list"},
                 {"jsonrpc": "2.0", "id": 9, "method": "tools/call",
                  "params": {"name": "memory_add", "arguments": {"text": "也不该写"}}}]
        st, r = stack.call("POST", "/mcp", batch, key=None, headers=dict(HDR, **disc))
        assert st == 200 and len(r[0]["result"]["tools"]) == 3 and r[1]["result"]["isError"] is True
    assert _counts(stack) == before
    st, text = stack.call("GET", "/metrics", key=None)
    assert st == 200 and 'mem_gw_mcp_unbound_total{method="tools/call"}' in text
