# -*- coding: utf-8 -*-
"""Outbox, delivery to Mem0, the three memory tools, system ingest and housekeeping.

Data contract on every memory written through mem-gw (Mem0 metadata):
  status active|superseded|retracted, valid_from(_ts), valid_to(_ts) once no longer valid, created_at = conversation time,
  writer, source, raw_ref, outbox_id, attempt, write_kind, optional aspect / supersedes / superseded_by / status_reason.
Old memories are never rewritten or deleted by memory_update: only their metadata changes.
Scope: consumer -> Mem0 agent_id, subject -> Mem0 user_id, always inside one instance (config.Instance): every
function takes the instance first, and every instance has its own workers, housekeeping and readiness, so one
instance's Mem0 or database failing never stalls another's.
"""
import datetime as dt
import os
import socket
import threading
import time
import traceback
import uuid

from psycopg.types.json import Jsonb

from . import config as C
from .metrics import METRICS
from .store import (InstanceDown, M0Error, M0Rejected, conn, event, init_schema, iso, log, m0, m0_get, m0_rows, now,
                    parse_ts, rows_for_outbox)

OWNER = "%s:%d:%s" % (socket.gethostname(), os.getpid(), uuid.uuid4().hex[:8])
STOP = threading.Event()
READY = {}  # instance name -> True once its schema is in place
THREADS = []  # worker threads (joined on shutdown)
_THREADS_LOCK = threading.Lock()


class Conflict(Exception):
    """The memory an update targets is no longer active (changed by a later write)."""


# ------------------------------------------------------------------------------------------------------------- outbox
def enqueue(inst, kind, consumer, subject, payload, c=None, hold_s=0):
    """hold_s > 0: the background workers leave the row alone for that long, so the tool call that enqueued it gets
    the first (synchronous) delivery attempt; if that call dies, the workers pick the row up after hold_s."""
    oid = uuid.uuid4()
    own = c is None
    c = c or conn(inst)
    try:
        c.execute("INSERT INTO outbox (id, kind, consumer, subject, payload, next_at) "
                  "VALUES (%s,%s,%s,%s,%s, now() + make_interval(secs => %s))",
                  (oid, kind, consumer, subject, Jsonb(payload), hold_s))
    finally:
        if own:
            c.close()
    return str(oid)


# a subject's rows are delivered strictly in order: only the oldest pending row of a (consumer, subject) is claimable
CLAIM_SQL = """
UPDATE outbox SET lease_until = now() + make_interval(secs => %(lease)s), lease_owner = %(owner)s,
                  attempts = attempts + 1
WHERE id = (
  SELECT o.id FROM outbox o
  WHERE o.status = 'pending' {due} AND (o.lease_until IS NULL OR o.lease_until < now())
    {only}
    AND NOT EXISTS (SELECT 1 FROM outbox p WHERE p.status = 'pending' AND p.consumer = o.consumer
                    AND p.subject = o.subject AND p.created_at < o.created_at)
  ORDER BY o.created_at LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING *
"""


def claim(c, only_id=None):
    # the inline attempt of a tool call ignores next_at (the row is held back from the workers for it)
    sql = CLAIM_SQL.format(only="AND o.id = %(oid)s" if only_id else "", due="" if only_id else "AND o.next_at <= now()")
    return c.execute(sql, {"lease": C.LEASE_S, "owner": OWNER, "oid": only_id}).fetchone()


def base_meta(row, attempt, kind):
    p = row["payload"]
    occ = parse_ts(p.get("occurred_at"))
    meta = {"status": "active", "valid_from": iso(occ), "valid_from_ts": int(occ.timestamp()),
            "created_at": iso(occ), "writer": p.get("writer") or "system", "source": p.get("source"),
            "raw_ref": p.get("raw_ref"), "outbox_id": str(row["id"]), "attempt": attempt, "write_kind": kind}
    if p.get("aspect"):
        meta["aspect"] = p["aspect"]
    return {k: v for k, v in meta.items() if v is not None}


def obs_prompt(occ):
    wd = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()[occ.weekday()]
    return ("The new messages were actually exchanged at %s (Asia/Shanghai, %s). The Observation Date and Current Date "
            "sections above show the day they were imported, NOT when they were said. Resolve every relative time "
            "expression (yesterday, last week, next month, 昨天, 前天, 上周, 下个月, ...) against the actual conversation "
            "time above and write absolute dates into the memories." % (occ.strftime("%Y-%m-%d %H:%M"), wd))


def extract_prompt(occ, mode):
    """The Custom Instructions for an infer=true write: observation date (prompt / both mode) + GW_EXTRACT_INSTRUCTIONS."""
    parts = [obs_prompt(occ)] if mode in ("prompt", "both") else []
    if C.EXTRACT_INSTRUCTIONS:
        parts.append(C.EXTRACT_INSTRUCTIONS)
    return " ".join(parts) or None


def m0_add(inst, row, attempt, messages, infer, extra_meta=None, prompt=None):
    p = row["payload"]
    meta = base_meta(row, attempt, row["kind"])
    meta.update(extra_meta or {})
    body = {"messages": messages, "user_id": row["subject"], "agent_id": row["consumer"], "metadata": meta, "infer": infer}
    if p.get("expires_on"):
        body["expiration_date"] = p["expires_on"]
    if prompt:
        body["prompt"] = prompt
    st, r = m0(inst, "POST", "/memories", body)
    if st not in (200, 201):
        raise M0Rejected("mem0 add rejected %s %s" % (st, str(r)[:300]))
    res = r.get("results", []) if isinstance(r, dict) else (r or [])
    return [x.get("id") for x in res if x.get("id")]


def m0_set_meta(inst, mid, meta):
    st, r = m0(inst, "PUT", "/memories/%s" % mid, {"metadata": meta})
    if st not in (200, 201):
        raise M0Rejected("mem0 update rejected %s %s" % (st, str(r)[:300]))


def deliver(inst, c, row):
    """Deliver one outbox row. Returns progress; raises M0Error (retry), M0Rejected / ValueError (dead), Conflict."""
    attempt = row["attempts"]
    p, prog = row["payload"], dict(row["progress"] or {})
    cons, subj = row["consumer"], row["subject"]
    existing = rows_for_outbox(inst, row["id"])
    if row["kind"] in ("ingest", "add"):
        if existing:  # an earlier attempt landed (response lost / timed out after the write)
            prog.update(memory_ids=[x["id"] for x in existing], landed_before=True)
            return prog
        if row["kind"] == "ingest":
            occ = parse_ts(p.get("occurred_at"))
            mode = C.OBS_DATE_MODE
            stamp = "[对话时间 %s] " % occ.astimezone(C.TZ8).strftime("%Y-%m-%d %H:%M") if mode in ("prefix", "both") else ""
            msgs = [{"role": m["role"], "content": stamp + m["content"]} for m in p["messages"]]
            ids = m0_add(inst, row, attempt, msgs, True, prompt=extract_prompt(occ, mode))
            for mid in ids:
                event(c, cons, subj, "extracted", mid, row["id"], "system:mem0", raw_ref=p.get("raw_ref"))
            if not ids:
                event(c, cons, subj, "extracted_empty", None, row["id"], "system:mem0", raw_ref=p.get("raw_ref"))
        else:
            ids = m0_add(inst, row, attempt, [{"role": "user", "content": p["text"]}], False)
            for mid in ids:
                event(c, cons, subj, "added", mid, row["id"], p.get("writer"), aspect=p.get("aspect"))
        prog.update(memory_ids=ids, extracted_empty=(not ids))
        return prog
    if row["kind"] == "update":
        old_id = p["old_id"]
        old = m0_get(inst, old_id)
        if not old:
            raise ValueError("memory %s no longer exists" % old_id)
        old_status = old["payload"].get("status", "active")
        if old_status != "active":
            if prog.get("new_id") and old["payload"].get("superseded_by") == prog["new_id"]:
                prog["old_marked"] = old_status  # finished by an earlier attempt
                return prog
            if prog.get("new_id"):  # our replacement exists but the old one was changed by someone else
                m0_set_meta(inst, prog["new_id"], {"status": "retracted", "status_reason": "conflict",
                                             "status_changed_by": "system:mem-gw", "status_changed_at": iso(now())})
            raise Conflict("memory %s is already %s (by %s)" % (old_id, old_status, old["payload"].get("superseded_by")))
        if not prog.get("new_id"):
            if existing:
                prog["new_id"] = existing[0]["id"]
            else:
                ids = m0_add(inst, row, attempt, [{"role": "user", "content": p["new_text"]}], False,
                             {"supersedes": old_id})
                if not ids:
                    raise ValueError("mem0 add returned no id")
                prog["new_id"] = ids[0]
            c.execute("UPDATE outbox SET progress = %s WHERE id = %s", (Jsonb(prog), row["id"]))
            event(c, cons, subj, "added", prog["new_id"], row["id"], p.get("writer"), supersedes=old_id)
        occ = parse_ts(p.get("occurred_at"))
        status = "superseded" if p["reason"] == "changed" else "retracted"
        m0_set_meta(inst, old_id, {"status": status, "valid_to": iso(occ), "valid_to_ts": int(occ.timestamp()),
                             "superseded_by": prog["new_id"], "status_reason": p["reason"],
                             "status_changed_by": p.get("writer") or "system", "status_changed_at": iso(now())})
        event(c, cons, subj, "status_changed", old_id, row["id"], p.get("writer"), to=status, reason=p["reason"],
              superseded_by=prog["new_id"])
        prog["old_marked"] = status
        return prog
    raise ValueError("unknown kind %s" % row["kind"])


def process(inst, c, row):
    retry = True
    try:
        prog = deliver(inst, c, row)
        c.execute("UPDATE outbox SET status='done', progress=%s, done_at=now(), lease_until=NULL, lease_owner=NULL, "
                  "last_error=NULL WHERE id=%s", (Jsonb(prog), row["id"]))
        METRICS.inc("mem_gw_deliveries_total", mem_instance=inst.name, kind=row["kind"], result="done")
        return "done", prog
    except Conflict as e:
        c.execute("UPDATE outbox SET status='conflict', lease_until=NULL, lease_owner=NULL, last_error=%s WHERE id=%s",
                  (str(e), row["id"]))
        event(c, row["consumer"], row["subject"], "conflict", row["payload"].get("old_id"), row["id"], None, error=str(e))
        METRICS.inc("mem_gw_deliveries_total", mem_instance=inst.name, kind=row["kind"], result="conflict")
        log(inst.name, "CONFLICT", row["id"], e)
        return "conflict", str(e)
    except M0Error as e:
        err = str(e)
    except (M0Rejected, ValueError, KeyError) as e:
        err, retry = str(e) or repr(e), False
    except Exception as e:  # noqa  (DB hiccup, bug): retry, the outbox row is the source of truth
        err = repr(e)[:500]
        traceback.print_exc()
    age = (now() - row["created_at"]).total_seconds()
    if retry and row["redrives"] == 0 and age < C.RETRY_WINDOW_S:
        delay = C.BACKOFF[min(row["attempts"] - 1, len(C.BACKOFF) - 1)]
        c.execute("UPDATE outbox SET next_at = now() + make_interval(secs => %s), lease_until=NULL, lease_owner=NULL, "
                  "last_error=%s WHERE id=%s", (delay, err, row["id"]))
        METRICS.inc("mem_gw_deliveries_total", mem_instance=inst.name, kind=row["kind"], result="retry")
        return "pending", err
    c.execute("UPDATE outbox SET status='dead', retryable=%s, first_dead_at=coalesce(first_dead_at, now()), "
              "last_dead_at=now(), lease_until=NULL, lease_owner=NULL, last_error=%s WHERE id=%s",
              (retry, err, row["id"]))
    if row["redrives"] == 0:
        event(c, row["consumer"], row["subject"], "dead", None, row["id"], None, retryable=retry, error=err[:300])
    METRICS.inc("mem_gw_deliveries_total", mem_instance=inst.name, kind=row["kind"], result="dead")
    log(inst.name, "DEAD", row["id"], "retryable" if retry else "permanent", err)
    return "dead", err


def try_inline(inst, oid):
    """Tool calls deliver once synchronously; if the row is queued behind others or fails, the workers take over."""
    with conn(inst) as c:
        row = claim(c, only_id=oid)
        if not row:
            # behind earlier writes of the same subject: hand it to the workers right away (they keep the order)
            c.execute("UPDATE outbox SET next_at = now() WHERE id = %s AND status = 'pending' AND lease_until IS NULL",
                      (oid,))
            return "queued", None
        return process(inst, c, row)


def worker_loop(inst, n):
    while not STOP.is_set():
        try:
            with conn(inst) as c:
                while not STOP.is_set():
                    row = claim(c)
                    if not row:
                        STOP.wait(1)
                        continue
                    process(inst, c, row)
        except Exception as e:  # noqa  (this instance's database is away: only its own workers wait)
            log(inst.name, "worker", n, repr(e)[:200])
            STOP.wait(3)


def _thread(target, *args):
    t = threading.Thread(target=target, args=args, daemon=True)
    t.start()
    with _THREADS_LOCK:
        THREADS.append(t)
    return t


def start_instance(inst):
    """Create the instance's schema (retrying in the background while its database is away), then start its workers
    and housekeeping. An instance that cannot start stays not-ready; the others are unaffected."""
    def run():
        delay = 2
        while not STOP.is_set():
            try:
                init_schema(inst)
                break
            except Exception as e:  # noqa
                log(inst.name, "waiting for pg", repr(e)[:200])
                STOP.wait(delay)
                delay = min(delay * 2, 60)
        if STOP.is_set():
            return
        READY[inst.name] = True
        log(inst.name, "ready: workers %d, mem0 %s, db %s / %s" % (inst.workers, inst.m0_url, inst.gw_db, inst.m0_db))
        for i in range(inst.workers):
            _thread(worker_loop, inst, i)
        _thread(housekeeping_loop, inst)
    threading.Thread(target=run, daemon=True).start()


def require_ready(inst):
    if not READY.get(inst.name):
        raise InstanceDown("instance %s is not available (its database is not reachable yet)" % inst.name)


def release_leases():
    """On shutdown: give rows this process still holds back to the queue at once (delivery is idempotent)."""
    total = 0
    for inst in C.INSTANCES.values():
        if not READY.get(inst.name):
            continue
        try:
            with conn(inst) as c:
                n = c.execute("UPDATE outbox SET lease_until=NULL, lease_owner=NULL WHERE lease_owner=%s "
                              "AND status='pending'", (OWNER,)).rowcount
            log(inst.name, "released leases", n)
            total += n
        except Exception as e:  # noqa
            log(inst.name, "could not release leases", repr(e)[:200])
    log("released leases", total)
    return total


# ------------------------------------------------------------------------------------------------------ housekeeping
def reconcile(inst):
    """Several attempts of one outbox row landed: keep the lowest attempt, delete the rest (via Mem0, history kept).
    Only rows finished within the lookback window are checked."""
    with conn(inst) as c:
        ids = [r["id"] for r in c.execute(
            "SELECT id::text AS id FROM outbox WHERE status='done' AND done_at > now() - make_interval(secs => %s)",
            (C.RECONCILE_LOOKBACK_S,)).fetchall()]
    if not ids:
        return {"duplicate_groups": 0, "deleted": 0, "checked": 0}
    rows = m0_rows(inst, "payload->>'outbox_id' = ANY(%s)", (ids,))
    by = {}
    for r in rows:
        by.setdefault(r["payload"]["outbox_id"], []).append(r)
    deleted, groups = 0, 0
    with conn(inst) as c:
        for oid, rs in by.items():
            atts = sorted({int(r["payload"].get("attempt", 0)) for r in rs})
            if len(atts) < 2:
                continue
            groups += 1
            for r in rs:
                a = int(r["payload"].get("attempt", 0))
                if a != atts[0]:
                    m0(inst, "DELETE", "/memories/%s" % r["id"])
                    c.execute("INSERT INTO reconcile_log (outbox_id, deleted_memory_id, kept_attempt, deleted_attempt) "
                              "VALUES (%s,%s,%s,%s)", (oid, r["id"], atts[0], a))
                    event(c, r["payload"].get("agent_id") or "", r["payload"].get("user_id") or "", "deleted_duplicate",
                          r["id"], oid, "system:reconcile", kept_attempt=atts[0], deleted_attempt=a)
                    deleted += 1
    return {"duplicate_groups": groups, "deleted": deleted, "checked": len(ids)}


def expiry_end(expires_on):
    """expires_on (YYYY-MM-DD, Asia/Shanghai) means "valid through that day": the memory stops being valid at the next
    day's 00:00 +08:00. This is the valid_to the expiry sweep writes and what `at` / default searches compare against."""
    d = dt.date.fromisoformat(str(expires_on)[:10]) + dt.timedelta(days=1)
    return dt.datetime.combine(d, dt.time(), tzinfo=C.TZ8)


def expire_sweep(inst):
    today = now().date().isoformat()
    rows = m0_rows(inst, "payload->>'status' = 'active' AND payload ? 'expiration_date' AND payload->>'expiration_date' < %s",
                   (today,))
    n = 0
    with conn(inst) as c:
        for r in rows:
            d = expiry_end(r["payload"]["expiration_date"])
            vf = r["payload"].get("valid_from")
            if vf:  # written with an expires_on already in the past: never let valid_to fall before valid_from
                d = max(d, parse_ts(vf))
            m0_set_meta(inst, r["id"], {"status": "superseded", "valid_to": iso(d), "valid_to_ts": int(d.timestamp()),
                                  "status_reason": "expired", "status_changed_by": "system:expiry",
                                  "status_changed_at": iso(now())})
            event(c, r["payload"].get("agent_id") or "", r["payload"].get("user_id") or "", "status_changed", r["id"],
                  None, "system:expiry", to="superseded", reason="expired")
            n += 1
    return {"expired": n}


def redrive(inst, ids=None, force=False):
    """Put dead rows back into the queue. Automatic: retryable rows whose last death is older than REDRIVE_EVERY_S and
    whose first death is within REDRIVE_FOR_S. Manual (ids given, force): any dead row."""
    with conn(inst) as c:
        if ids:
            rows = c.execute("UPDATE outbox SET status='pending', next_at=now(), redrives=redrives+1, lease_until=NULL "
                             "WHERE status='dead' AND id::text = ANY(%s) " + ("" if force else "AND retryable ") +
                             "RETURNING id::text AS id, consumer, subject", (ids,)).fetchall()
        else:
            rows = c.execute(
                "UPDATE outbox SET status='pending', next_at=now(), redrives=redrives+1, lease_until=NULL "
                "WHERE status='dead' AND retryable AND last_dead_at <= now() - make_interval(secs => %s) "
                "AND first_dead_at > now() - make_interval(secs => %s) RETURNING id::text AS id, consumer, subject",
                (C.REDRIVE_EVERY_S, C.REDRIVE_FOR_S)).fetchall()
        for r in rows:
            event(c, r["consumer"], r["subject"], "redriven", None, r["id"], "system:redrive" if not ids else "admin")
    if rows:
        METRICS.inc("mem_gw_redrives_total", len(rows), mem_instance=inst.name)
        log(inst.name, "redriven", len(rows))
    return {"redriven": [r["id"] for r in rows]}


def housekeeping_loop(inst):
    last_redrive = 0.0
    last_sweep = time.time()
    while not STOP.wait(C.TICK_S):
        try:
            if time.time() - last_redrive >= min(C.REDRIVE_EVERY_S, 600):
                last_redrive = time.time()
                redrive(inst)
            if time.time() - last_sweep >= C.HOUSEKEEPING_EVERY_S:
                last_sweep = time.time()
                log(inst.name, "housekeeping", reconcile(inst), expire_sweep(inst))
        except Exception as e:  # noqa
            log(inst.name, "housekeeping", repr(e)[:300])


# ------------------------------------------------------------------------------------------------------------- tools
def fmt_memory(x):
    md = x.get("metadata") or {}
    out = {"id": x.get("id"), "text": x.get("memory"), "status": md.get("status"), "valid_from": md.get("valid_from")}
    for k in ("valid_to", "status_reason", "superseded_by", "supersedes", "aspect", "writer"):
        if md.get(k):
            out[k] = md[k]
    if x.get("expiration_date"):
        out["expires_on"] = x["expiration_date"]
    out["_outbox_id"] = md.get("outbox_id")
    return out


def _siblings(inst, consumer, subject, results):
    """Other active memories extracted from the same write as a hit (Mem0 splits one multi-turn fact into several)."""
    oids = sorted({m["_outbox_id"] for m in results if m.get("_outbox_id")})
    if not oids:
        return
    seen = {m["id"] for m in results}
    rows = m0_rows(inst, "payload->>'outbox_id' = ANY(%s) AND payload->>'user_id' = %s AND payload->>'agent_id' = %s "
                   "AND coalesce(payload->>'status', 'active') = 'active'", (oids, subject, consumer))
    by = {}
    for r in rows:
        if r["id"] not in seen:
            by.setdefault(r["payload"]["outbox_id"], []).append(r)
    for m in results:
        rel = by.get(m.get("_outbox_id")) or []
        if rel:
            m["related"] = [{"id": r["id"], "text": r["payload"].get("data"), "valid_from": r["payload"].get("valid_from")}
                            for r in sorted(rel, key=lambda r: r["id"])[:C.SIBLINGS_MAX]]


def pending_writes(inst, consumer, subject):
    with conn(inst) as c:
        rows = c.execute(
            "SELECT id::text AS id, kind, payload, status, created_at FROM outbox WHERE consumer=%s AND subject=%s "
            "AND kind IN ('add','update') AND status IN ('pending','dead') ORDER BY created_at DESC LIMIT %s",
            (consumer, subject, C.PENDING_MAX)).fetchall()
    out = []
    for r in rows:
        p = r["payload"]
        item = {"outbox_id": r["id"], "kind": r["kind"], "state": "queued" if r["status"] == "pending" else "failed",
                "text": p.get("text") if r["kind"] == "add" else p.get("new_text"), "queued_at": iso(r["created_at"])}
        if r["kind"] == "update":
            item.update(replaces=p.get("old_id"), reason=p.get("reason"))
        out.append(item)
    return out


def _valid_at(m, t):
    """Was this search hit valid at epoch t? It must be before BOTH ends it may have: valid_to (set when it was
    superseded / retracted / swept) and its expiry end. A memory can expire at 00:00 and be updated at 00:05 before
    the sweep (runs every GW_HOUSEKEEPING_EVERY_S) reached it; valid_to is then 00:05 but it was already invalid at
    00:03. A non-active hit without valid_to is never valid."""
    if m.get("valid_to"):
        if parse_ts(m["valid_to"]).timestamp() <= t:
            return False
    elif m["status"] != "active":
        return False
    return not m.get("expires_on") or expiry_end(m["expires_on"]).timestamp() > t


def tool_search(inst, consumer, subject, query, top_k=5, include_history=False, at=None):
    require_ready(inst)
    t0 = time.time()
    top_k = max(1, min(int(top_k or 5), 50))
    filters = {"user_id": subject, "agent_id": consumer}
    body = {"query": query, "top_k": top_k}
    if at:
        t = int(parse_ts(at).timestamp())
        filters["status"] = {"in": ["active", "superseded"]}
        filters["valid_from_ts"] = {"lte": t}
        body["top_k"] = top_k * 3
        body["show_expired"] = True
    elif include_history:
        filters["status"] = {"in": ["active", "superseded", "retracted"]}
        body["show_expired"] = True
    else:
        filters["status"] = "active"
    body["filters"] = filters
    warning = None
    try:
        st, r = m0(inst, "POST", "/search", body, timeout=60)
    except M0Error as e:  # store down: still show the caller's queued writes (read-your-writes)
        st, r, warning = 200, {"results": []}, "memory store unavailable (%s); only queued writes are shown" % str(e)[:120]
    if st != 200:
        raise M0Rejected("search failed %s %s" % (st, str(r)[:300]))
    res = r.get("results", []) if isinstance(r, dict) else (r or [])
    out = [fmt_memory(x) for x in res]
    if at:
        out = [m for m in out if _valid_at(m, t)][:top_k]
    elif not include_history:  # an expired memory the sweep has not reached yet (Mem0 itself hides it by UTC date)
        t_now = now().timestamp()
        out = [m for m in out if _valid_at(m, t_now)]
    if C.SIBLINGS and out:
        _siblings(inst, consumer, subject, out)
    for m in out:
        m.pop("_outbox_id", None)
    resp = {"results": out}
    if warning:
        resp["warning"] = warning
    pend = pending_writes(inst, consumer, subject)
    if pend:
        resp["pending"] = pend
        changing = {p["replaces"]: p for p in pend if p.get("replaces")}
        for m in out:
            if m["id"] in changing:
                m["pending_change"] = {"outbox_id": changing[m["id"]]["outbox_id"], "reason": changing[m["id"]]["reason"]}
    METRICS.inc("mem_gw_search_seconds_sum", time.time() - t0, mem_instance=inst.name)
    METRICS.inc("mem_gw_search_seconds_count", mem_instance=inst.name)
    return resp


def _write_result(oid, st, info, done_fields):
    res = {"outbox_id": oid, "state": st}
    if st == "done":
        res.update(done_fields(info))
    elif st == "queued":
        res["note"] = "queued behind earlier writes of this subject; memory_search shows it under `pending` until stored"
    elif st == "pending":
        res["note"] = "Mem0 is unavailable; the write is kept and retried automatically (shown under `pending`)"
    elif info:
        res["error"] = str(info)[:300]
    return res


def tool_add(inst, consumer, subject, a, writer):
    require_ready(inst)
    if not (a.get("text") or "").strip():
        raise ValueError("text is required")
    payload = {"text": a["text"], "aspect": a.get("aspect"), "expires_on": a.get("expires_on"),
               "writer": writer, "source": a.get("source"), "raw_ref": a.get("raw_ref"),
               "occurred_at": a.get("occurred_at") or iso(now())}
    oid = enqueue(inst, "add", consumer, subject, payload, hold_s=C.INLINE_HOLD_S)
    st, info = try_inline(inst, oid)
    return _write_result(oid, st, info, lambda i: {"id": (i.get("memory_ids") or [None])[0]})


def tool_update(inst, consumer, subject, a, writer):
    require_ready(inst)
    if a.get("reason") not in ("changed", "mistaken"):
        raise ValueError("reason must be changed or mistaken")
    if not (a.get("new_text") or "").strip():
        raise ValueError("new_text is required")
    old = m0_get(inst, a.get("id") or "")
    if not old:
        return {"error": "memory %s not found" % a.get("id")}
    pl = old["payload"]
    if pl.get("user_id") != subject or pl.get("agent_id") != consumer:
        return {"error": "memory %s not found" % a["id"]}  # do not reveal other scopes
    if pl.get("status", "active") != "active":
        return {"error": "memory %s is already %s" % (a["id"], pl.get("status"))}
    payload = {"old_id": a["id"], "new_text": a["new_text"], "reason": a["reason"],
               "writer": writer, "source": a.get("source"), "raw_ref": a.get("raw_ref"),
               "aspect": a.get("aspect") or pl.get("aspect"), "occurred_at": a.get("occurred_at") or iso(now())}
    oid = enqueue(inst, "update", consumer, subject, payload, hold_s=C.INLINE_HOLD_S)
    st, info = try_inline(inst, oid)
    return _write_result(oid, st, info, lambda i: {"new_id": i.get("new_id"), "old_status": i.get("old_marked")})


def ingest(inst, a, writer):
    """System write: raw messages + outbox row in one transaction; Mem0 extracts (infer=true), no conflict check."""
    require_ready(inst)
    for k in ("consumer", "subject", "messages"):
        if not a.get(k):
            raise ValueError("%s is required" % k)
    occ = parse_ts(a.get("occurred_at"))
    with conn(inst) as c:
        with c.transaction():
            ids = []
            for m in a["messages"]:
                r = c.execute("INSERT INTO raw_message (consumer, subject, role, name, content, occurred_at, writer, source) "
                              "VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                              (a["consumer"], a["subject"], m["role"], m.get("name"), m["content"], occ,
                               a.get("writer") or writer, a.get("source"))).fetchone()
                ids.append(r["id"])
            raw_ref = "raw:" + ",".join(str(i) for i in ids)
            oid = enqueue(inst, "ingest", a["consumer"], a["subject"],
                          {"messages": [{"role": m["role"], "content": m["content"]} for m in a["messages"]],
                           "occurred_at": iso(occ), "writer": a.get("writer") or writer, "source": a.get("source"),
                           "raw_ref": raw_ref}, c)
    return {"outbox_id": oid, "raw_ref": raw_ref}


# -------------------------------------------------------------------------------------------------------- admin/stats
def gauges():
    """Per instance (label mem_instance). One instance failing only sets its own mem_gw_instance_up to 0;
    mem_gw_up is 1 only when every instance answered."""
    out, all_up = [], 1
    for inst in C.INSTANCES.values():
        L = ("mem_instance", inst.name)
        try:
            if not READY.get(inst.name):
                raise InstanceDown(inst.name)
            rows = []
            with conn(inst) as c:
                for r in c.execute("SELECT kind, status, count(*) AS n FROM outbox GROUP BY 1,2").fetchall():
                    rows.append(("mem_gw_outbox", (("kind", r["kind"]), L, ("status", r["status"])), r["n"]))
                r = c.execute("SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0) AS s FROM outbox "
                              "WHERE status='pending'").fetchone()
                rows.append(("mem_gw_outbox_oldest_pending_seconds", (L,), round(float(r["s"]), 1)))
                r = c.execute("SELECT count(*) AS n FROM outbox WHERE status='dead' AND (NOT coalesce(retryable, false) "
                              "OR first_dead_at <= now() - make_interval(secs => %s))", (C.REDRIVE_FOR_S,)).fetchone()
                rows.append(("mem_gw_dead_unrecoverable", (L,), r["n"]))
                r = c.execute("SELECT count(*) AS n FROM outbox WHERE status='conflict'").fetchone()
                rows.append(("mem_gw_conflicts", (L,), r["n"]))
            out += rows
            out.append(("mem_gw_instance_up", (L,), 1))
        except Exception:  # noqa
            out.append(("mem_gw_instance_up", (L,), 0))
            all_up = 0
    out.append(("mem_gw_up", (), all_up))
    return out


def stats(inst):
    require_ready(inst)
    out = {"instance": inst.name}
    with conn(inst) as c:
        out["outbox"] = c.execute("SELECT kind, status, count(*) n, max(attempts) max_attempts FROM outbox "
                                  "GROUP BY 1,2 ORDER BY 1,2").fetchall()
        out["raw_messages"] = c.execute("SELECT count(*) n FROM raw_message").fetchone()["n"]
        out["events"] = c.execute("SELECT count(*) n FROM memory_event").fetchone()["n"]
        out["reconciled_deleted"] = c.execute("SELECT count(*) n FROM reconcile_log").fetchone()["n"]
    rows = m0_rows(inst, "true", ())
    out["memories"] = len(rows)
    by_status = {}
    for r in rows:
        k = r["payload"].get("status", "<missing>")
        by_status[k] = by_status.get(k, 0) + 1
    out["by_status"] = by_status
    return out


def outbox_rows(inst, ids):
    with conn(inst) as c:
        return c.execute("SELECT id::text id, kind, consumer, subject, status, attempts, redrives, retryable, progress, "
                         "last_error, created_at, done_at, first_dead_at, last_dead_at FROM outbox WHERE id::text = ANY(%s)",
                         (ids,)).fetchall()
