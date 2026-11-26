# -*- coding: utf-8 -*-
"""HTTP entry points.

  POST /mcp                    MCP (Streamable HTTP, JSON responses) for agents. Identity comes ONLY from mcp-router:
                               x-mcp-router-caller (verified LiteLLM user id) + x-mem-consumer + x-mem-subject, checked
                               against GW_BINDINGS; the binding names the instance. The tools have no consumer / subject
                               / instance argument.
                               A verified caller without a scope (router discovery route, M-299) may initialize and list
                               the tools; its tools/call gets isError "not enabled" and touches no instance or data.
  POST /v1/ingest              system writes (raw conversation), service key with scope `ingest`
  POST /v1/tools/<tool>        the same three tools over REST, service key with scope `tools`
  GET|POST /v1/admin/...       stats / outbox / redrive / reconcile / expire / export, service key with scope `admin`
                               REST bodies (admin GET: query string) carry `instance` (may be left out when there is
                               only one) and, where it applies, consumer / subject.
  GET /health (process + per-instance readiness, never fails because of one instance), /livez, /metrics
"""
import hmac
import json
import signal
import threading
import time
import traceback
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from . import config as C
from . import core
from .export import export_scope
from .metrics import METRICS, render
from .store import M0Error, M0Rejected, log

SERVER_NAME = "mem-gw"
VERSION = "1.0.0"
PROTOCOL_VERSIONS = ["2025-06-18", "2025-03-26", "2024-11-05"]
INSTRUCTIONS = (
    "Long-term memory of the current subject. Before answering anything that may depend on what was said or decided "
    "earlier, call memory_search. To remember something new call memory_add. When a stored fact changed or was wrong, "
    "do NOT add a contradicting memory: call memory_update with the id from memory_search (reason=changed if things "
    "changed, mistaken if it was wrong). Results under `pending` are writes that are stored but not indexed yet.")
# initialize for a caller without a binding (M-299): it may see the tools, so say up front that it cannot use them
INSTRUCTIONS_NOT_ENABLED = (
    "Long-term memory is NOT enabled for this caller: the tools are listed but every call returns `not_enabled`. "
    "Do not call them.")
NOT_ENABLED = ("记忆服务未对当前身份开通，无法查询或写入记忆；请不要重试，需要开通请联系管理员。"
               " (memory is not enabled for this caller)")

TOOLS = [
    {"name": "memory_search",
     "description": "Search the subject's memories. By default returns only currently valid memories, each with id, text, "
                    "status and valid_from. include_history=true also returns superseded / retracted ones with valid_to "
                    "and status_reason; `at` (ISO time) returns what was valid at that moment.",
     "inputSchema": {"type": "object", "properties": {
         "query": {"type": "string", "description": "what to look for, in natural language"},
         "top_k": {"type": "integer", "minimum": 1, "maximum": 50, "default": 5},
         "include_history": {"type": "boolean", "default": False},
         "at": {"type": "string", "description": "optional ISO 8601 time, e.g. 2026-03-01T12:00:00+08:00"}},
         "required": ["query"], "additionalProperties": False}},
    {"name": "memory_add",
     "description": "Store one new memory (a self-contained sentence). Do not use it to correct an existing memory; "
                    "use memory_update for that.",
     "inputSchema": {"type": "object", "properties": {
         "text": {"type": "string"},
         "aspect": {"type": "string", "description": "optional short topic label, e.g. residence, job, preference"},
         "expires_on": {"type": "string", "description": "optional YYYY-MM-DD after which the memory stops being valid"}},
         "required": ["text"], "additionalProperties": False}},
    {"name": "memory_update",
     "description": "Replace a memory that is no longer right. The old memory is kept as history (marked superseded when "
                    "reason=changed, retracted when reason=mistaken); new_text becomes a new valid memory.",
     "inputSchema": {"type": "object", "properties": {
         "id": {"type": "string", "description": "id of the memory to replace (from memory_search)"},
         "new_text": {"type": "string"},
         "reason": {"type": "string", "enum": ["changed", "mistaken"]}},
         "required": ["id", "new_text", "reason"], "additionalProperties": False}},
]


class HttpError(Exception):
    def __init__(self, code, msg):
        super().__init__(msg)
        self.code = code


# --------------------------------------------------------------------------------------------------------------- auth
def service_key(headers, scope):
    auth = headers.get("Authorization") or ""
    if not auth.startswith("Bearer "):
        raise HttpError(401, "service key required")
    h = C.key_hash(auth[7:].strip())
    for k in C.SERVICE_KEYS:
        if hmac.compare_digest(k.get("sha256", ""), h):
            if scope not in (k.get("scopes") or []):
                raise HttpError(403, "key %s lacks scope %s" % (k.get("name"), scope))
            return k
    raise HttpError(401, "unknown service key")


def resolve_instance(name):
    try:
        return C.instance(name)
    except LookupError as e:
        raise HttpError(400, str(e))


def key_allows(k, inst, consumer=None, subject=None, scoped=True):
    """inst: the instance the request goes to. scoped=False (admin calls that span an instance): only the instance."""
    def ok(lst, v):
        lst = lst or []
        return "*" in lst or v in lst
    if not ok(k.get("instances", ["*"]), inst.name):
        raise HttpError(403, "key %s may not use instance %s" % (k.get("name"), inst.name))
    if scoped and not (ok(k.get("consumers"), consumer) and ok(k.get("subjects"), subject)):
        raise HttpError(403, "key %s may not use %s/%s" % (k.get("name"), consumer, subject))


def mcp_identity(headers):
    """(caller, inst, consumer, subject) for a bound caller; (caller, None, None, None) for a verified caller the router
    sent without a scope (M-299: every verified caller may discover the tools, only bound ones may call them).
    The scope headers are all-or-nothing: one without the other, or a pair that does not match the binding, is refused."""
    caller = headers.get("x-mcp-router-caller") or ""
    consumer = headers.get("x-mem-consumer") or ""
    subject = headers.get("x-mem-subject") or ""
    if not caller:
        raise HttpError(401, "missing router identity")
    if not consumer and not subject:
        return caller, None, None, None
    if not (consumer and subject):
        raise HttpError(401, "incomplete router identity")
    b = C.BINDINGS.get(caller)
    if not b or b.get("consumer") != consumer or b.get("subject") != subject:
        raise HttpError(403, "caller is not bound to this scope")
    try:
        inst = C.instance(b.get("instance"))
    except LookupError:
        raise HttpError(403, "caller's binding names no usable instance")
    return caller, inst, consumer, subject


# ---------------------------------------------------------------------------------------------------------------- MCP
# metric label values for requests from unbound callers (anything else is counted as "other": bounded label set)
MCP_METHODS = ("initialize", "ping", "tools/list", "tools/call", "resources/list", "prompts/list")


def call_tool(inst, name, args, consumer, subject, writer, transport):
    METRICS.inc("mem_gw_tool_calls_total", tool=name, transport=transport, mem_instance=inst.name)
    args = dict(args or {})
    if name == "memory_search":
        return core.tool_search(inst, consumer, subject, args.get("query") or "", args.get("top_k", 5),
                                bool(args.get("include_history", False)), args.get("at"))
    if name == "memory_add":
        return core.tool_add(inst, consumer, subject, args, writer)
    if name == "memory_update":
        return core.tool_update(inst, consumer, subject, args, writer)
    raise KeyError(name)


def mcp_one(msg, ident):
    """Handle one JSON-RPC message; returns a response dict or None for notifications."""
    mid = msg.get("id")
    method = msg.get("method")
    if mid is None:  # notification (notifications/initialized, cancelled, ...)
        return None

    def ok(result):
        return {"jsonrpc": "2.0", "id": mid, "result": result}

    def err(code, text):
        return {"jsonrpc": "2.0", "id": mid, "error": {"code": code, "message": text}}

    caller, inst, consumer, subject = ident
    bound = inst is not None
    if not bound:
        METRICS.inc("mem_gw_mcp_unbound_total", method=method if method in MCP_METHODS else "other")
    if method == "initialize":
        want = (msg.get("params") or {}).get("protocolVersion")
        return ok({"protocolVersion": want if want in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0],
                   "capabilities": {"tools": {"listChanged": False}},
                   "serverInfo": {"name": SERVER_NAME, "version": VERSION},
                   "instructions": INSTRUCTIONS if bound else INSTRUCTIONS_NOT_ENABLED})
    if method == "ping":
        return ok({})
    if method == "tools/list":
        return ok({"tools": TOOLS})
    if method == "tools/call":
        p = msg.get("params") or {}
        name = p.get("name")
        if name not in {t["name"] for t in TOOLS}:
            return err(-32602, "unknown tool %s" % name)
        if not bound:
            # discovery only: nothing below this point (instance, Mem0, outbox, raw messages) is reached
            log("mcp tools/call refused: caller %s is not bound (tool %s)" % (caller, name))
            return ok({"content": [{"type": "text", "text": json.dumps({"error": NOT_ENABLED, "code": "not_enabled"},
                                                                       ensure_ascii=False)}],
                       "isError": True})
        try:
            res = call_tool(inst, name, p.get("arguments"), consumer, subject, writer=consumer, transport="mcp")
            is_err = isinstance(res, dict) and "error" in res and len(res) == 1
        except (ValueError, M0Rejected) as e:
            res, is_err = {"error": str(e)[:300]}, True
        except M0Error as e:
            res, is_err = {"error": "memory store temporarily unavailable: %s" % str(e)[:200]}, True
        return ok({"content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False, default=str)}],
                   "isError": is_err})
    if method in ("resources/list", "prompts/list"):
        return ok({method.split("/")[0]: []})
    return err(-32601, "method not found: %s" % method)


# --------------------------------------------------------------------------------------------------------------- HTTP
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "mem-gw"

    def log_message(self, fmt, *args):
        pass

    def send(self, code, obj, ctype="application/json; charset=utf-8", headers=None):
        if obj is None:
            b = b""
        elif isinstance(obj, (bytes, str)):
            b = obj.encode() if isinstance(obj, str) else obj
        else:
            b = json.dumps(obj, ensure_ascii=False, default=str).encode()
        self.send_response(code)
        if b or code != 202:
            self.send_header("Content-Type", ctype)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        if b:
            self.wfile.write(b)
        METRICS.inc("mem_gw_requests_total", route=self._route, code=code)

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n > 2 * 1024 * 1024:
            raise HttpError(413, "body too large")
        try:
            return json.loads(self.rfile.read(n) or b"{}")
        except ValueError:
            raise HttpError(400, "invalid JSON")

    def _dispatch(self, fn):
        self._route = urlparse(self.path).path
        if self._route.startswith("/v1/tools/"):
            self._route = "/v1/tools"
        try:
            fn()
        except HttpError as e:
            self.send(e.code, {"error": str(e)})
        except (ValueError, KeyError, M0Rejected) as e:
            self.send(400, {"error": (str(e) or repr(e))[:500]})
        except M0Error as e:
            self.send(503, {"error": str(e)[:500]})
        except Exception as e:  # noqa
            traceback.print_exc()
            self.send(500, {"error": repr(e)[:500]})

    def do_GET(self):
        self._dispatch(self._get)

    def do_POST(self):
        self._dispatch(self._post)

    def do_DELETE(self):
        self._dispatch(lambda: self.send(405, {"error": "sessions are stateless"}, headers={"Allow": "POST"}))

    def _get(self):
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        if u.path == "/livez":
            return self.send(200, {"ok": True})
        if u.path == "/health":
            return self.send(200, {"ok": True, "instances": {n: bool(core.READY.get(n)) for n in C.INSTANCES}})
        if u.path == "/metrics":
            return self.send(200, render(core.gauges()), "text/plain; version=0.0.4; charset=utf-8")
        if u.path == "/mcp":
            return self.send(405, {"error": "use POST (no server-initiated stream)"}, headers={"Allow": "POST"})
        if u.path.startswith("/v1/admin/"):
            k = service_key(self.headers, "admin")
            inst = resolve_instance(q.get("instance"))
            key_allows(k, inst, scoped=False)
            if u.path == "/v1/admin/stats":
                return self.send(200, core.stats(inst))
            if u.path == "/v1/admin/export":
                core.require_ready(inst)
                return self.send(200, export_scope(inst, q.get("consumer"), q.get("subject")))
        raise HttpError(404, "not found")

    def _post(self):
        u = urlparse(self.path)
        if u.path == "/mcp":
            return self._mcp()
        a = self.body()
        if u.path == "/v1/ingest":
            k = service_key(self.headers, "ingest")
            inst = resolve_instance(a.pop("instance", None))
            key_allows(k, inst, a.get("consumer"), a.get("subject"))
            return self.send(202, core.ingest(inst, a, writer="key:%s" % k.get("name")))
        if u.path.startswith("/v1/tools/"):
            k = service_key(self.headers, "tools")
            inst = resolve_instance(a.pop("instance", None))
            cons, subj = a.pop("consumer", None), a.pop("subject", None)
            key_allows(k, inst, cons, subj)
            name = u.path.rsplit("/", 1)[1]
            if name not in {t["name"] for t in TOOLS}:
                raise HttpError(404, "unknown tool")
            writer = a.pop("writer", None) or "key:%s" % k.get("name")
            return self.send(200, call_tool(inst, name, a, cons, subj, writer, transport="rest"))
        if u.path.startswith("/v1/admin/"):
            k = service_key(self.headers, "admin")
            inst = resolve_instance(a.get("instance"))
            key_allows(k, inst, scoped=False)
            core.require_ready(inst)
            if u.path == "/v1/admin/outbox":
                return self.send(200, {"rows": core.outbox_rows(inst, a["ids"])})
            if u.path == "/v1/admin/redrive":
                return self.send(200, core.redrive(inst, a.get("ids") or None, force=bool(a.get("force"))))
            if u.path == "/v1/admin/reconcile":
                return self.send(200, core.reconcile(inst))
            if u.path == "/v1/admin/expire":
                return self.send(200, core.expire_sweep(inst))
        raise HttpError(404, "not found")

    def _mcp(self):
        ident = mcp_identity(self.headers)
        msg = self.body()
        hdr = {}
        if isinstance(msg, list):
            out = [r for r in (mcp_one(m, ident) for m in msg) if r is not None]
            return self.send(200, out) if out else self.send(202, None)
        if msg.get("method") == "initialize":
            hdr["Mcp-Session-Id"] = uuid.uuid4().hex
        r = mcp_one(msg, ident)
        if r is None:
            return self.send(202, None)
        return self.send(200, r, headers=hdr)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def serve():
    for inst in C.INSTANCES.values():
        core.start_instance(inst)
    httpd = Server(("0.0.0.0", C.LISTEN_PORT), Handler)

    def on_term(signum, frame):
        log("signal", signum, "- stopping")
        core.STOP.set()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)
    log("mem-gw listening :%d, instances %s, obs-date %s, owner %s" % (
        C.LISTEN_PORT, ",".join("%s(%d)" % (i.name, i.workers) for i in C.INSTANCES.values()), C.OBS_DATE_MODE,
        core.OWNER))
    httpd.serve_forever()
    deadline = time.time() + 20
    with core._THREADS_LOCK:
        workers = list(core.THREADS)
    for t in workers:
        t.join(max(0.1, deadline - time.time()))
    try:
        core.release_leases()
    except Exception:  # noqa
        traceback.print_exc()
    log("stopped")
