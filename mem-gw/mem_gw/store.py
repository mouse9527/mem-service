# -*- coding: utf-8 -*-
"""Storage helpers, always for one instance (config.Instance): its mem-gw database, its Mem0 HTTP API, read-only
queries on its Mem0 vector table."""
import datetime as dt
import json
import time
import urllib.error
import urllib.request

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from . import config as C
from .metrics import METRICS


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


def conn(inst, db=None):
    return psycopg.connect(dbname=db or inst.gw_db, autocommit=True, row_factory=dict_row, connect_timeout=10, **inst.pg)


SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_message (
  id bigserial PRIMARY KEY, consumer text NOT NULL, subject text NOT NULL, role text NOT NULL, name text,
  content text NOT NULL, occurred_at timestamptz NOT NULL, writer text, source text, created_at timestamptz DEFAULT now());
CREATE INDEX IF NOT EXISTS raw_message_scope ON raw_message (consumer, subject, id);
CREATE TABLE IF NOT EXISTS outbox (
  id uuid PRIMARY KEY, kind text NOT NULL, consumer text NOT NULL, subject text NOT NULL, payload jsonb NOT NULL,
  status text NOT NULL DEFAULT 'pending', attempts int NOT NULL DEFAULT 0, progress jsonb NOT NULL DEFAULT '{}',
  last_error text, next_at timestamptz NOT NULL DEFAULT now(), lease_until timestamptz,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(), done_at timestamptz);
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS lease_owner text;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS retryable boolean;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS first_dead_at timestamptz;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS last_dead_at timestamptz;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS redrives int NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (consumer, subject, created_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS outbox_dead ON outbox (last_dead_at) WHERE status = 'dead';
CREATE INDEX IF NOT EXISTS outbox_done_at ON outbox (done_at) WHERE status = 'done';
CREATE TABLE IF NOT EXISTS reconcile_log (
  id bigserial PRIMARY KEY, outbox_id uuid, deleted_memory_id text, kept_attempt int, deleted_attempt int,
  at timestamptz DEFAULT now());
CREATE TABLE IF NOT EXISTS memory_event (
  id bigserial PRIMARY KEY, at timestamptz NOT NULL DEFAULT clock_timestamp(),
  consumer text NOT NULL, subject text NOT NULL, event text NOT NULL, memory_id text, outbox_id uuid,
  actor text, detail jsonb NOT NULL DEFAULT '{}');
CREATE INDEX IF NOT EXISTS memory_event_scope ON memory_event (consumer, subject, id);
CREATE INDEX IF NOT EXISTS memory_event_memory ON memory_event (memory_id);
"""


def init_schema(inst):
    """One attempt; raises when the instance's database is not reachable (the caller retries in the background)."""
    with conn(inst) as c:
        c.execute(SCHEMA)


def event(c, consumer, subject, name, memory_id=None, outbox_id=None, actor=None, **detail):
    c.execute("INSERT INTO memory_event (consumer, subject, event, memory_id, outbox_id, actor, detail) "
              "VALUES (%s,%s,%s,%s,%s,%s,%s)",
              (consumer, subject, name, memory_id, outbox_id, actor, Jsonb(detail)))


# ---------------------------------------------------------------------------------------------------------------- time
def now():
    return dt.datetime.now(C.TZ8)


def parse_ts(s):
    if not s:
        return now()
    if isinstance(s, dt.datetime):
        d = s
    else:
        d = dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    return d if d.tzinfo else d.replace(tzinfo=C.TZ8)


def iso(d):
    return d.astimezone(C.TZ8).isoformat()


# ---------------------------------------------------------------------------------------------------------- Mem0 HTTP
class M0Error(Exception):
    """Mem0 (or the LLM behind it) failed in a way worth retrying: 5xx, 408, 429, timeout, connection error."""


class InstanceDown(M0Error):
    """The instance's own database is not reachable / not initialised yet; other instances are not affected."""


class M0Rejected(Exception):
    """Mem0 refused the request (4xx): retrying will not help."""


def m0(inst, method, path, body=None, timeout=None):
    h = {"Content-Type": "application/json"}
    if inst.m0_key:
        h["X-API-Key"] = inst.m0_key
    data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
    req = urllib.request.Request(inst.m0_url + path, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout or C.M0_TIMEOUT) as r:
            b = r.read()
            return r.status, (json.loads(b) if b else None)
    except urllib.error.HTTPError as e:
        b = e.read()[:500].decode(errors="replace")
        if e.code >= 500 or e.code in (408, 429):
            METRICS.inc("mem_gw_mem0_errors_total", kind="http_%d" % e.code, mem_instance=inst.name)
            raise M0Error("mem0 %d %s" % (e.code, b))
        return e.code, b
    except Exception as e:  # timeout, refused, reset
        METRICS.inc("mem_gw_mem0_errors_total", kind="transport", mem_instance=inst.name)
        raise M0Error("mem0 %s" % repr(e)[:300])


# ------------------------------------------------------------------------------------- Mem0 vector table (read only)
def m0_rows(inst, where, params):
    try:
        with conn(inst, inst.m0_db) as c:
            return c.execute("SELECT id::text AS id, payload FROM %s WHERE %s" % (inst.m0_table, where), params).fetchall()
    except psycopg.errors.UndefinedTable:
        return []


def m0_get(inst, mid):
    rows = m0_rows(inst, "id::text = %s", (mid,))
    return rows[0] if rows else None


def rows_for_outbox(inst, oid):
    return m0_rows(inst, "payload->>'outbox_id' = %s", (str(oid),))
