# -*- coding: utf-8 -*-
"""All settings come from the environment (Deployment env / Secret). Nothing here is a secret by default."""
import datetime as dt
import hashlib
import json
import os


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

# Mem0 server (only mem-gw talks to it; NetworkPolicy enforces that)
M0_URL = os.environ.get("M0_URL", "http://mem0:8000").rstrip("/")
M0_KEY = os.environ.get("M0_ADMIN_KEY", "")
M0_TIMEOUT = _float("GW_M0_TIMEOUT", 30)
M0_DB = os.environ.get("M0_DB", "mem0")
M0_TABLE = os.environ.get("M0_TABLE", "memories_1024")

# PostgreSQL (mem_gw database + read-only queries on Mem0's vector table)
PG = dict(
    host=os.environ.get("PG_HOST", "postgresql.db.svc.cluster.local"),
    port=_int("PG_PORT", 5432),
    user=os.environ.get("PG_USER", "mem_svc"),
    password=os.environ.get("PG_PASSWORD", ""),
)
GW_DB = os.environ.get("GW_DB", "mem_gw")

LISTEN_PORT = _int("GW_PORT", 8080)
WORKERS = _int("GW_WORKERS", 4)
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
# mem-gw checks the three against this table: {"<litellm user id>": {"consumer": "...", "subject": "..."}}
BINDINGS = _json("GW_BINDINGS", {})
# REST (/v1/...): service keys. [{"name": "...", "sha256": "<hex of the key>", "scopes": ["ingest","tools","admin"],
#                                 "consumers": ["*"] | [...], "subjects": ["*"] | [...]}]
SERVICE_KEYS = _json("GW_SERVICE_KEYS", [])


def key_hash(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()
