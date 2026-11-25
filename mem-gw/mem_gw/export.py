# -*- coding: utf-8 -*-
"""Export / import that does not depend on Mem0's GET /memories (capped at 1000 rows, no paging).

export: reads Mem0's vector table (payload only; vectors are rebuilt on import) and mem_gw's raw_message, memory_event,
        outbox tables; writes one JSONL file per table + manifest.json (row counts and sha256 of every file).
import: writes memories into an (empty) Mem0 through its API with infer=false, keeping status / valid_* / created_at /
        raw_ref and every other metadata key; supersedes / superseded_by are remapped to the new ids in a second pass.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import sys

from . import config as C
from .store import conn, m0, m0_rows

RESERVED = {"data", "hash", "user_id", "agent_id", "run_id", "created_at", "updated_at", "expiration_date",
            "text_lemmatized", "attributed_to", "role", "actor_id"}


def _scope_where(consumer, subject, cons_col, subj_col):
    where, params = ["true"], []
    if consumer:
        where.append(cons_col + " = %s")
        params.append(consumer)
    if subject:
        where.append(subj_col + " = %s")
        params.append(subject)
    return " AND ".join(where), tuple(params)


def export_scope(consumer=None, subject=None):
    w, p = _scope_where(consumer, subject, "payload->>'agent_id'", "payload->>'user_id'")
    mems = m0_rows(w + " ORDER BY id", p)
    out = {"memories": mems}
    w, p = _scope_where(consumer, subject, "consumer", "subject")
    with conn() as c:
        out["raw_messages"] = c.execute("SELECT * FROM raw_message WHERE " + w + " ORDER BY id", p).fetchall()
        out["memory_events"] = c.execute("SELECT * FROM memory_event WHERE " + w + " ORDER BY id", p).fetchall()
        out["outbox"] = c.execute("SELECT * FROM outbox WHERE " + w + " ORDER BY created_at", p).fetchall()
    return out


def _dump(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, default=str)


def export_dir(out, consumer=None, subject=None):
    os.makedirs(out, exist_ok=True)
    data = export_scope(consumer, subject)
    manifest = {"exported_at": dt.datetime.now(C.TZ8).isoformat(), "consumer": consumer, "subject": subject,
                "mem0_table": C.M0_TABLE, "files": {}}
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


def import_dir(src):
    """Re-create memories in the Mem0 that M0_URL points at. Returns {old_id: new_id}."""
    mapping = {}
    rows = []
    with open(os.path.join(src, "memories.jsonl"), encoding="utf-8") as f:
        for line in f:
            rows.append(json.loads(line))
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
        st, res = m0("POST", "/memories", body)
        if st not in (200, 201):
            raise SystemExit("import failed for %s: %s %s" % (r["id"], st, str(res)[:300]))
        ids = [x.get("id") for x in (res.get("results") if isinstance(res, dict) else res) or [] if x.get("id")]
        mapping[r["id"]] = ids[0]
    for r in rows:
        pl = r["payload"]
        fix = {k: mapping[pl[k]] for k in ("supersedes", "superseded_by") if pl.get(k) in mapping}
        if fix:
            st, res = m0("PUT", "/memories/%s" % mapping[r["id"]], {"metadata": fix})
            if st not in (200, 201):
                raise SystemExit("remap failed for %s: %s" % (r["id"], st))
    return mapping


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python -m mem_gw")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("serve")
    e = sub.add_parser("export")
    e.add_argument("--out", required=True)
    e.add_argument("--consumer")
    e.add_argument("--subject")
    e.add_argument("--keep", type=int, default=0, help="keep only the newest N sibling export directories")
    i = sub.add_parser("import")
    i.add_argument("--src", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "serve":
        from .server import serve
        serve()
    elif a.cmd == "export":
        m = export_dir(a.out, a.consumer, a.subject)
        print(json.dumps(m, ensure_ascii=False))
        if a.keep:
            parent = os.path.dirname(os.path.abspath(a.out))
            dirs = sorted(d for d in os.listdir(parent) if d.startswith("export-") and os.path.isdir(os.path.join(parent, d)))
            for d in dirs[:-a.keep]:
                import shutil
                shutil.rmtree(os.path.join(parent, d))
                print("removed old export", d, file=sys.stderr)
    elif a.cmd == "import":
        m = import_dir(a.src)
        print(json.dumps({"imported": len(m)}))
