# -*- coding: utf-8 -*-
"""A stand-in for the Mem0 server REST API (f93aba4 server/main.py) backed by a PG table shaped like Mem0's pgvector
collection (id, payload jsonb; metadata keys flattened into payload), so mem-gw's direct table reads work unchanged.

infer=true: one memory per message; a message containing "||" yields one memory per part (multi-fact extraction).
Fault switch: POST /__fault {"mode": "pass|500|add_500|land_then_500|hang", "count": n (optional), "hang_s": s}.
GET /__requests returns the recorded POST /memories bodies.
"""
import datetime as dt
import hashlib
import json
import re
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

RESERVED = {"data", "hash", "user_id", "agent_id", "run_id", "created_at", "updated_at", "expiration_date"}
PREFIX = re.compile(r"^\[对话时间 [^\]]+\]\s*")


class FakeMem0:
    def __init__(self, dsn, table, port):
        self.dsn, self.table, self.port = dsn, table, port
        self.fault = {"mode": "pass", "count": None, "hang_s": 5}
        self.requests = []
        self.lock = threading.Lock()
        with self.conn() as c:
            c.execute("CREATE TABLE IF NOT EXISTS %s (id uuid PRIMARY KEY, payload jsonb NOT NULL)" % table)
        self.httpd = ThreadingHTTPServer(("127.0.0.1", port), self.handler())
        self.httpd.daemon_threads = True
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def conn(self):
        return psycopg.connect(self.dsn, autocommit=True, row_factory=dict_row)

    def set_fault(self, mode, count=None, hang_s=5):
        self.fault = {"mode": mode, "count": count, "hang_s": hang_s}

    def _tick(self):
        """Returns the active fault mode for this request, consuming one from count."""
        with self.lock:
            m = self.fault["mode"]
            if m == "pass":
                return m
            if self.fault["count"] is not None:
                if self.fault["count"] <= 0:
                    self.fault["mode"] = "pass"
                    return "pass"
                self.fault["count"] -= 1
            return m

    def rows(self):
        with self.conn() as c:
            return c.execute("SELECT id::text AS id, payload FROM %s ORDER BY id" % self.table).fetchall()

    def insert(self, text, user_id, agent_id, meta, expiration_date=None):
        mid = str(uuid.uuid4())
        pl = {k: v for k, v in (meta or {}).items()}
        pl.update(data=text, hash=hashlib.md5(text.encode()).hexdigest(), user_id=user_id, agent_id=agent_id)
        pl.setdefault("created_at", dt.datetime.now(dt.timezone.utc).isoformat())
        if expiration_date:
            pl["expiration_date"] = expiration_date
        with self.conn() as c:
            c.execute("INSERT INTO %s (id, payload) VALUES (%%s, %%s)" % self.table, (mid, Jsonb(pl)))
        return mid

    def get(self, mid):
        with self.conn() as c:
            return c.execute("SELECT id::text AS id, payload FROM %s WHERE id::text = %%s" % self.table, (mid,)).fetchone()

    @staticmethod
    def serialize(r, score=None):
        pl = r["payload"]
        out = {"id": r["id"], "memory": pl.get("data"), "hash": pl.get("hash"), "created_at": pl.get("created_at"),
               "user_id": pl.get("user_id"), "agent_id": pl.get("agent_id"),
               "metadata": {k: v for k, v in pl.items() if k not in RESERVED}}
        if pl.get("expiration_date"):
            out["expiration_date"] = pl["expiration_date"]
        if score is not None:
            out["score"] = score
        return out

    @staticmethod
    def match(pl, filters):
        for k, v in (filters or {}).items():
            have = pl.get(k)
            if isinstance(v, dict):
                if "in" in v and have not in v["in"]:
                    return False
                if "lte" in v and (have is None or float(have) > float(v["lte"])):
                    return False
                if "gt" in v and (have is None or float(have) <= float(v["gt"])):
                    return False
            elif have != v:
                return False
        return True

    def search(self, body):
        q = body.get("query") or ""
        today = dt.date.today().isoformat()
        hits = []
        for r in self.rows():
            pl = r["payload"]
            if not self.match(pl, body.get("filters")):
                continue
            if not body.get("show_expired") and pl.get("expiration_date") and pl["expiration_date"][:10] < today:
                continue
            text = pl.get("data") or ""
            score = sum(1 for ch in set(q) if ch.strip() and ch in text) / max(1, len(set(q)))
            if score > 0:
                hits.append((score, r))
        hits.sort(key=lambda t: (-t[0], t[1]["id"]))
        return [self.serialize(r, s) for s, r in hits[: int(body.get("top_k") or 10)]]

    def handler(fake):
        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def send(self, code, obj):
                b = json.dumps(obj, ensure_ascii=False).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)

            def body(self):
                n = int(self.headers.get("Content-Length") or 0)
                return json.loads(self.rfile.read(n) or b"{}")

            def faulted(self, write):
                """Applies the fault mode. Returns True when the request was answered with a failure."""
                if self.path.startswith("/__"):
                    return False
                mode = fake._tick()
                if mode == "500" or (mode == "add_500" and write):
                    self.send(500, {"detail": "injected"})
                    return True
                if mode == "hang":
                    time.sleep(fake.fault["hang_s"])
                    self.send(504, {"detail": "injected hang"})
                    return True
                return False

            def do_GET(self):
                if self.path == "/__requests":
                    return self.send(200, fake.requests)
                if self.faulted(False):
                    return
                m = re.match(r"^/memories/([0-9a-f-]+)$", self.path)
                if m:
                    r = fake.get(m.group(1))
                    return self.send(200, fake.serialize(r)) if r else self.send(404, {"detail": "not found"})
                self.send(404, {"detail": "not found"})

            def do_POST(self):
                b = self.body()
                if self.path == "/__fault":
                    fake.set_fault(b.get("mode", "pass"), b.get("count"), b.get("hang_s", 5))
                    return self.send(200, fake.fault)
                if self.path == "/memories":
                    mode = fake._tick()
                    if mode in ("500", "add_500"):
                        return self.send(500, {"detail": "injected"})
                    if mode == "hang":
                        time.sleep(fake.fault["hang_s"])
                        return self.send(504, {"detail": "injected hang"})
                    fake.requests.append(b)
                    meta = b.get("metadata") or {}
                    texts = []
                    for msg in b["messages"]:
                        content = msg["content"]
                        if b.get("infer") is False:
                            texts.append(content)
                        else:
                            texts += [PREFIX.sub("", p).strip() for p in content.split("||") if p.strip()]
                    ids = [fake.insert(t, b.get("user_id"), b.get("agent_id"), meta, b.get("expiration_date"))
                           for t in texts]
                    if mode == "land_then_500":
                        return self.send(500, {"detail": "injected after write"})
                    return self.send(200, {"results": [{"id": i, "memory": t, "event": "ADD"} for i, t in zip(ids, texts)]})
                if self.faulted(False):
                    return
                if self.path == "/search":
                    return self.send(200, {"results": fake.search(b)})
                self.send(404, {"detail": "not found"})

            def do_PUT(self):
                b = self.body()
                if self.faulted(True):
                    return
                m = re.match(r"^/memories/([0-9a-f-]+)$", self.path)
                r = fake.get(m.group(1)) if m else None
                if not r:
                    return self.send(404, {"detail": "not found"})
                pl = r["payload"]
                pl.update(b.get("metadata") or {})
                if b.get("text"):
                    pl["data"] = b["text"]
                with fake.conn() as c:
                    c.execute("UPDATE %s SET payload=%%s WHERE id::text=%%s" % fake.table, (Jsonb(pl), r["id"]))
                self.send(200, {"message": "Memory updated successfully!"})

            def do_DELETE(self):
                if self.faulted(True):
                    return
                m = re.match(r"^/memories/([0-9a-f-]+)$", self.path)
                if not m:
                    return self.send(404, {"detail": "not found"})
                with fake.conn() as c:
                    c.execute("DELETE FROM %s WHERE id::text=%%s" % fake.table, (m.group(1),))
                self.send(200, {"message": "Memory deleted successfully!"})

        return H
