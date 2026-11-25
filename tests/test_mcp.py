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


def test_mcp_identity_is_required(stack):
    init = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}}
    hdr = {"Accept": "application/json, text/event-stream"}
    assert stack.call("POST", "/mcp", init, key=None, headers=hdr)[0] == 401
    wrong = dict(IDENT, **{"x-mem-subject": "someone-else"})
    assert stack.call("POST", "/mcp", init, key=None, headers=dict(hdr, **wrong))[0] == 403
    unknown = dict(IDENT, **{"x-mcp-router-caller": "not-bound"})
    assert stack.call("POST", "/mcp", init, key=None, headers=dict(hdr, **unknown))[0] == 403
    st, r = stack.call("POST", "/mcp", init, key=None, headers=dict(hdr, **IDENT))
    assert st == 200 and r["result"]["protocolVersion"] == "2025-06-18"
