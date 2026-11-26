# -*- coding: utf-8 -*-
"""Export / import / verify, always for one instance (`--instance`; may be left out when there is only one).
None of it depends on Mem0's GET /memories (capped at 1000 rows, no paging).

export: reads the instance's Mem0 vector table (payload only; vectors are rebuilt on import) and its mem-gw tables
        raw_message, memory_event, outbox, optionally only one consumer / subject; one JSONL file per table +
        manifest.json (row counts and sha256 of every file).
import: into an instance that holds none of the exported rows yet:
        - memories through its Mem0 API with infer=false, keeping status / valid_* / created_at / raw_ref and every
          other metadata key; supersedes / superseded_by are remapped to the new ids in a second pass;
        - raw_message with the same ids (so every raw_ref stays valid), memory_event with memory ids remapped.
        outbox is exported for the record only: it is a delivery queue, not memory.
verify: compares an export directory with what an instance holds after the import (every memory field, the
        supersedes chain, raw messages, events) and reports rows that do not belong to the export; exit 1 on any
        difference.
"""
import argparse
import collections
import datetime as dt
import hashlib
import json
import os
import shutil
import sys

from psycopg.types.json import Jsonb

from . import config as C
from .store import conn, init_schema, m0, m0_rows

RESERVED = {"data", "hash", "user_id", "agent_id", "run_id", "created_at", "updated_at", "expiration_date",
            "text_lemmatized", "attributed_to", "role", "actor_id"}
# compared one by one by verify (supersedes / superseded_by are compared after remapping)
MEM_FIELDS = ("data", "user_id", "agent_id", "status", "valid_from", "valid_from_ts", "valid_to", "valid_to_ts",
              "expiration_date", "created_at", "writer", "source", "raw_ref", "aspect", "status_reason", "write_kind",
              "outbox_id")
RAW_FIELDS = ("id", "consumer", "subject", "role", "name", "content", "occurred_at", "writer", "source", "created_at")
EVENT_FIELDS = ("at", "consumer", "subject", "event", "outbox_id", "actor", "detail")


def _scope_where(consumer, subject, cons_col, subj_col):
    where, params = ["true"], []
    if consumer:
        where.append(cons_col + " = %s")
        params.append(consumer)
    if subject:
        where.append(subj_col + " = %s")
        params.append(subject)
    return " AND ".join(where), tuple(params)


def export_scope(inst, consumer=None, subject=None):
    w, p = _scope_where(consumer, subject, "payload->>'agent_id'", "payload->>'user_id'")
    mems = m0_rows(inst, w + " ORDER BY id", p)
    out = {"memories": mems}
    w, p = _scope_where(consumer, subject, "consumer", "subject")
    with conn(inst) as c:
        out["raw_messages"] = c.execute("SELECT * FROM raw_message WHERE " + w + " ORDER BY id", p).fetchall()
        out["memory_events"] = c.execute("SELECT * FROM memory_event WHERE " + w + " ORDER BY id", p).fetchall()
        out["outbox"] = c.execute("SELECT * FROM outbox WHERE " + w + " ORDER BY created_at", p).fetchall()
    return out


def _dump(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, default=str)


def _norm(obj):
    """The value as it reads back from an export file (datetimes become the same strings)."""
    return json.loads(_dump(obj))


def export_dir(inst, out, consumer=None, subject=None):
    os.makedirs(out, exist_ok=True)
    data = export_scope(inst, consumer, subject)
    manifest = {"exported_at": dt.datetime.now(C.TZ8).isoformat(), "instance": inst.name, "consumer": consumer,
                "subject": subject, "mem0_table": inst.m0_table, "files": {}}
    for name, rows in data.items():
        path = os.path.join(out, name + ".jsonl")
        h = hashlib.sha256()
        with open(path, "w", encoding="utf-8") as f:
            for r in rows:
                line = _dump(r) + "\n"
                f.write(line)
                h.update(line.encode())
        manifest["files"][name + ".jsonl"] = {"rows": len(rows), "sha256": h.hexdigest()}
    with open(os.path.join(out, "manifest.json"), "w", encoding="utf-8") as f:
        f.write(json.dumps(manifest, ensure_ascii=False, indent=2))
    return manifest


def _read(src, name):
    path = os.path.join(src, name + ".jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def check_manifest(src):
    """Returns (manifest, [files whose row count or sha256 differ from the manifest])."""
    with open(os.path.join(src, "manifest.json"), encoding="utf-8") as f:
        man = json.load(f)
    bad = []
    for fname, info in man.get("files", {}).items():
        path = os.path.join(src, fname)
        if not os.path.exists(path):
            bad.append(fname)
            continue
        with open(path, "rb") as f:
            b = f.read()
        if hashlib.sha256(b).hexdigest() != info.get("sha256") or b.count(b"\n") != info.get("rows"):
            bad.append(fname)
    return man, bad


def import_dir(inst, src):
    """Re-create an export in `inst`. Returns counts and {old_id: new_id}."""
    man, bad = check_manifest(src)
    if bad:
        raise SystemExit("export files do not match their manifest: %s" % ", ".join(bad))
    init_schema(inst)
    rows, raws, events = _read(src, "memories"), _read(src, "raw_messages"), _read(src, "memory_events")
    # refuse to import twice or over other rows with the same raw ids (raw_ref must keep pointing at the right text)
    if rows and m0_rows(inst, "payload->>'imported_from' = ANY(%s)", ([r["id"] for r in rows],)):
        raise SystemExit("memories of this export are already in instance %s" % inst.name)
    if raws:
        with conn(inst) as c:
            n = c.execute("SELECT count(*) AS n FROM raw_message WHERE id = ANY(%s)", ([r["id"] for r in raws],)).fetchone()["n"]
        if n:
            raise SystemExit("instance %s already has %d raw_message rows with the exported ids" % (inst.name, n))
    mapping = {}
    for r in rows:
        pl = r["payload"]
        meta = {k: v for k, v in pl.items() if k not in RESERVED}
        if pl.get("created_at"):
            meta["created_at"] = pl["created_at"]
        meta["imported_from"] = r["id"]
        body = {"messages": [{"role": "user", "content": pl.get("data") or ""}], "infer": False, "metadata": meta}
        for k in ("user_id", "agent_id", "run_id", "expiration_date"):
            if pl.get(k):
                body[k] = pl[k]
        st, res = m0(inst, "POST", "/memories", body)
        if st not in (200, 201):
            raise SystemExit("import failed for %s: %s %s" % (r["id"], st, str(res)[:300]))
        ids = [x.get("id") for x in (res.get("results") if isinstance(res, dict) else res) or [] if x.get("id")]
        if len(ids) != 1:
            raise SystemExit("import of %s returned %d ids" % (r["id"], len(ids)))
        mapping[r["id"]] = ids[0]
    for r in rows:
        pl = r["payload"]
        fix = {k: mapping[pl[k]] for k in ("supersedes", "superseded_by") if pl.get(k) in mapping}
        if fix:
            st, res = m0(inst, "PUT", "/memories/%s" % mapping[r["id"]], {"metadata": fix})
            if st not in (200, 201):
                raise SystemExit("remap failed for %s: %s" % (r["id"], st))
    with conn(inst) as c:
        with c.transaction():
            for r in raws:
                c.execute("INSERT INTO raw_message (id, consumer, subject, role, name, content, occurred_at, writer, "
                          "source, created_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                          tuple(r.get(k) for k in RAW_FIELDS))
            if raws:
                c.execute("SELECT setval(pg_get_serial_sequence('raw_message', 'id'), (SELECT max(id) FROM raw_message))")
            for e in events:
                c.execute("INSERT INTO memory_event (at, consumer, subject, event, memory_id, outbox_id, actor, detail) "
                          "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                          (e["at"], e["consumer"], e["subject"], e["event"], mapping.get(e.get("memory_id"), e.get("memory_id")),
                           e.get("outbox_id"), e.get("actor"), Jsonb(e.get("detail") or {})))
    return {"instance": inst.name, "memories": len(mapping), "raw_messages": len(raws), "memory_events": len(events),
            "mapping": mapping}


def verify_dir(inst, src):
    """Compare an export with what `inst` holds. Every exported row must be there unchanged, nothing else may be."""
    man, bad = check_manifest(src)
    problems = ["file %s does not match the manifest" % f for f in bad]
    rows, raws, events = _read(src, "memories"), _read(src, "raw_messages"), _read(src, "memory_events")

    # the export itself holds only the scope it was made for
    out_of_scope = 0
    if man.get("consumer") or man.get("subject"):
        def inside(cons, subj):
            return (not man.get("consumer") or cons == man["consumer"]) and (not man.get("subject") or subj == man["subject"])
        out_of_scope = (sum(1 for r in rows if not inside(r["payload"].get("agent_id"), r["payload"].get("user_id")))
                        + sum(1 for r in raws + events if not inside(r.get("consumer"), r.get("subject"))))
        if out_of_scope:
            problems.append("%d exported rows are outside %s/%s" % (out_of_scope, man.get("consumer"), man.get("subject")))

    # memories
    target = m0_rows(inst, "true ORDER BY id", ())
    by_from = {t["payload"].get("imported_from"): t for t in target if t["payload"].get("imported_from")}
    new_of = {old: t["id"] for old, t in by_from.items()}
    src_ids = {r["id"] for r in rows}
    for r in rows:
        t = by_from.get(r["id"])
        if not t:
            problems.append("memory %s is missing" % r["id"])
            continue
        for k in MEM_FIELDS:
            want, have = _norm(r["payload"].get(k)), _norm(t["payload"].get(k))
            if want != have:
                problems.append("memory %s %s: export %r, instance %r" % (r["id"], k, want, have))
        for k in ("supersedes", "superseded_by"):
            want = r["payload"].get(k)
            if (new_of.get(want) if want else None) != t["payload"].get(k):
                problems.append("memory %s %s: export %r (new id %r), instance %r"
                                % (r["id"], k, want, new_of.get(want), t["payload"].get(k)))
    foreign = [t["id"] for t in target if t["payload"].get("imported_from") not in src_ids]
    if foreign:
        problems.append("%d memories in the instance are not from this export" % len(foreign))

    # raw messages (same ids) and events (memory ids remapped)
    with conn(inst) as c:
        traw = c.execute("SELECT * FROM raw_message ORDER BY id").fetchall()
        tev = c.execute("SELECT * FROM memory_event ORDER BY id").fetchall()
    traw_by = {r["id"]: _norm(r) for r in traw}
    for r in raws:
        t = traw_by.get(r["id"])
        if t is None:
            problems.append("raw_message %s is missing" % r["id"])
            continue
        for k in RAW_FIELDS:
            if r.get(k) != t.get(k):
                problems.append("raw_message %s %s differs" % (r["id"], k))
    raw_ids = {r["id"] for r in raws}
    foreign_raw = [r["id"] for r in traw if r["id"] not in raw_ids]
    if foreign_raw:
        problems.append("%d raw messages in the instance are not from this export" % len(foreign_raw))

    def ev_key(e, remap):
        mid = e.get("memory_id")
        return _dump([e.get(k) for k in EVENT_FIELDS] + [new_of.get(mid, mid) if remap else mid])
    want_ev = collections.Counter(ev_key(e, True) for e in events)
    have_ev = collections.Counter(ev_key(_norm(e), False) for e in tev)
    if want_ev != have_ev:
        problems.append("memory_event differs: %d missing, %d extra"
                        % (sum((want_ev - have_ev).values()), sum((have_ev - want_ev).values())))

    def by_status(ps):
        return dict(sorted(collections.Counter(p.get("status", "<missing>") for p in ps).items()))
    return {
        "instance": inst.name, "src": src, "scope": {"consumer": man.get("consumer"), "subject": man.get("subject"),
                                                     "from_instance": man.get("instance")},
        "memories": {"export": len(rows), "instance": len(target),
                     "by_status_export": by_status([r["payload"] for r in rows]),
                     "by_status_instance": by_status([t["payload"] for t in target])},
        "raw_messages": {"export": len(raws), "instance": len(traw)},
        "memory_events": {"export": len(events), "instance": len(tev)},
        "export_out_of_scope": out_of_scope, "foreign_memories": len(foreign), "foreign_raw_messages": len(foreign_raw),
        "problem_count": len(problems), "problems": problems[:50], "ok": not problems,
    }


def _inst(name):
    try:
        return C.instance(name)
    except LookupError as e:
        raise SystemExit(str(e))


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python -m mem_gw")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("serve")
    e = sub.add_parser("export")
    e.add_argument("--instance")
    e.add_argument("--out", required=True)
    e.add_argument("--consumer")
    e.add_argument("--subject")
    e.add_argument("--keep", type=int, default=0, help="keep only the newest N sibling export directories")
    i = sub.add_parser("import")
    i.add_argument("--instance")
    i.add_argument("--src", required=True)
    v = sub.add_parser("verify")
    v.add_argument("--instance")
    v.add_argument("--src", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "serve":
        from .server import serve
        serve()
    elif a.cmd == "export":
        m = export_dir(_inst(a.instance), a.out, a.consumer, a.subject)
        print(json.dumps(m, ensure_ascii=False))
        if a.keep:
            parent = os.path.dirname(os.path.abspath(a.out))
            dirs = sorted(d for d in os.listdir(parent) if d.startswith("export-") and os.path.isdir(os.path.join(parent, d)))
            for d in dirs[:-a.keep]:
                shutil.rmtree(os.path.join(parent, d))
                print("removed old export", d, file=sys.stderr)
    elif a.cmd == "import":
        r = import_dir(_inst(a.instance), a.src)
        print(json.dumps({k: v for k, v in r.items() if k != "mapping"}, ensure_ascii=False))
    elif a.cmd == "verify":
        r = verify_dir(_inst(a.instance), a.src)
        print(json.dumps(r, ensure_ascii=False, indent=2))
        if not r["ok"]:
            raise SystemExit(1)
