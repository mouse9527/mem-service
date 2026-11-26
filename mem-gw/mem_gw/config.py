# -*- coding: utf-8 -*-
"""All settings come from the environment (Deployment env / Secret). Nothing here is a secret by default."""
import datetime as dt
import hashlib
import json
import os
import re


def _int(name, default):
    return int(os.environ.get(name, default))


def _float(name, default):
    return float(os.environ.get(name, default))


def _json(name, default):
    raw = os.environ.get(name)
    if not raw:
        return default
    return json.loads(raw)


TZ8 = dt.timezone(dt.timedelta(hours=8))

# instances -----------------------------------------------------------------------------------------------------------
# Every instance is physically separate: its own Mem0 server, its own PG role and databases (Mem0 vectors, Mem0 app,
# and mem-gw's raw_message / outbox / memory_event), its own workers. mem-gw routes each caller / service request to one.
#
# GW_INSTANCES = {"<name>": {"m0_url": "http://mem0-<name>:8000", "m0_db": "mem0_<name>", "m0_table": "memories_1024",
#                            "gw_db": "mem_gw_<name>", "pg_user": "mem_<name>", "secret_dir": "/secrets/<name>",
#                            "workers": 2}}
#   secret_dir holds the files `pg-password` and `mem0-admin-key` (a mounted Secret); `pg_password` / `m0_key` may be
#   given inline instead (tests). pg_host / pg_port default to PG_HOST / PG_PORT.
# Without GW_INSTANCES there is one instance, GW_DEFAULT_INSTANCE (default "default"), built from the single-instance
# variables below (M0_URL, M0_ADMIN_KEY, M0_DB, M0_TABLE, GW_DB, PG_USER, PG_PASSWORD) - what the CronJobs use.
PG_HOST = os.environ.get("PG_HOST", "postgresql.db.svc.cluster.local")
PG_PORT = _int("PG_PORT", 5432)
WORKERS = _int("GW_WORKERS", 4)  # per instance, unless the instance sets `workers`
NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,30}$")


class Instance:
    def __init__(self, name, d):
        if not NAME_RE.match(name):
            raise SystemExit("bad instance name %r" % name)
        sec = d.get("secret_dir")

        def secret(fname, inline):
            if d.get(inline):
                return d[inline]
            if sec and os.path.exists(os.path.join(sec, fname)):
                with open(os.path.join(sec, fname)) as f:
                    return f.read().strip()
            return ""

        self.name = name
        self.m0_url = (d.get("m0_url") or "http://mem0-%s:8000" % name).rstrip("/")
        self.m0_key = secret("mem0-admin-key", "m0_key")
        self.m0_db = d.get("m0_db") or "mem0_" + name
        self.m0_table = d.get("m0_table") or "memories_1024"
        self.gw_db = d.get("gw_db") or "mem_gw_" + name
        self.pg = dict(host=d.get("pg_host") or PG_HOST, port=int(d.get("pg_port") or PG_PORT),
                       user=d.get("pg_user") or "mem_" + name, password=secret("pg-password", "pg_password"))
        self.workers = int(d.get("workers") or WORKERS)

    def __repr__(self):
        return "Instance(%s)" % self.name


def _legacy():
    return {"m0_url": os.environ.get("M0_URL", "http://mem0:8000"), "m0_key": os.environ.get("M0_ADMIN_KEY", ""),
            "m0_db": os.environ.get("M0_DB", "mem0"), "m0_table": os.environ.get("M0_TABLE", "memories_1024"),
            "gw_db": os.environ.get("GW_DB", "mem_gw"), "pg_user": os.environ.get("PG_USER", "mem_svc"),
            "pg_password": os.environ.get("PG_PASSWORD", "")}


def _load_instances():
    raw = _json("GW_INSTANCES", None)
    if not raw:
        raw = {os.environ.get("GW_DEFAULT_INSTANCE", "default"): _legacy()}
    out = {n: Instance(n, d or {}) for n, d in raw.items()}
    for attr in ("gw_db", "m0_db", "m0_url"):  # two instances must never share a store
        vals = [(getattr(i, attr), i.pg["host"], i.pg["port"]) if attr != "m0_url" else i.m0_url for i in out.values()]
        if len(set(vals)) != len(vals):
            raise SystemExit("GW_INSTANCES: two instances share %s" % attr)
    return out


INSTANCES = _load_instances()


def instance(name=None):
    """The named instance; without a name only when there is exactly one. Raises LookupError."""
    if not name:
        if len(INSTANCES) == 1:
            return next(iter(INSTANCES.values()))
        raise LookupError("instance is required (one of %s)" % ", ".join(sorted(INSTANCES)))
    if name not in INSTANCES:
        raise LookupError("unknown instance %s" % name)
    return INSTANCES[name]


M0_TIMEOUT = _float("GW_M0_TIMEOUT", 30)

LISTEN_PORT = _int("GW_PORT", 8080)
LEASE_S = _int("GW_LEASE_S", 120)
# a tool write is held back from the background workers this long, so the calling tool delivers it itself
INLINE_HOLD_S = _int("GW_INLINE_HOLD_S", 30)

# retries: the backoff list, then the last value repeated, until the retry window (since enqueue) is used up
BACKOFF = [int(x) for x in os.environ.get("GW_BACKOFF", "10,30,60,120,300,600,1800,3600").split(",")]
RETRY_WINDOW_S = _int("GW_RETRY_WINDOW_S", 24 * 3600)
# dead letters with a retryable error are re-driven every REDRIVE_EVERY_S, for REDRIVE_FOR_S after they first died
REDRIVE_EVERY_S = _int("GW_REDRIVE_EVERY_S", 1800)
REDRIVE_FOR_S = _int("GW_REDRIVE_FOR_S", 3 * 24 * 3600)
HOUSEKEEPING_EVERY_S = _int("GW_HOUSEKEEPING_EVERY_S", 600)
TICK_S = _float("GW_TICK_S", 30)
RECONCILE_LOOKBACK_S = _int("GW_RECONCILE_LOOKBACK_S", 25 * 3600)

# how the conversation time reaches Mem0's extraction prompt (OSS add() rejects `timestamp`):
#   prefix  "[对话时间 …]" in front of every message (verified 17/20 on relative dates in M-276)
#   prompt  the `prompt` (custom instructions) parameter of add()
#   both    both of the above
OBS_DATE_MODE = os.environ.get("GW_OBS_DATE_MODE", "prefix")
# extra instructions for Mem0's extraction on system writes (/v1/ingest, infer=true), sent as add()'s `prompt`, which
# fills the extraction prompt's "Custom Instructions" section (same slot as Mem0's server-level custom_instructions,
# which a `prompt` would override). In prompt mode they follow the observation-date text. Empty = none.
# M-281 (2026-11-26): keep the user's language; English wording (a Chinese-worded variant cost 1d recall, 0.667)
EXTRACT_INSTRUCTIONS = os.environ.get("GW_EXTRACT_INSTRUCTIONS", "").strip()
# search results: attach other active memories extracted from the same write (same outbox_id)
SIBLINGS = os.environ.get("GW_SIBLINGS", "1") == "1"
SIBLINGS_MAX = _int("GW_SIBLINGS_MAX", 3)
# search results: show the caller's own writes that are still queued (read-your-writes)
PENDING_MAX = _int("GW_PENDING_MAX", 10)

# identity -----------------------------------------------------------------------------------------------------------
# MCP (/mcp): mcp-router verifies LiteLLM's JWT and adds x-mcp-router-caller / x-mem-consumer / x-mem-subject.
# mem-gw checks the three against this table and routes to the binding's instance:
#   {"<litellm user id>": {"consumer": "...", "subject": "...", "instance": "..."}}
# `instance` may be left out only when there is exactly one instance.
BINDINGS = _json("GW_BINDINGS", {})
# REST (/v1/...): service keys. [{"name": "...", "sha256": "<hex of the key>", "scopes": ["ingest","tools","admin"],
#                                 "instances": ["*"] | [...] (default all), "consumers": ["*"] | [...],
#                                 "subjects": ["*"] | [...]}]
SERVICE_KEYS = _json("GW_SERVICE_KEYS", [])


def key_hash(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()
