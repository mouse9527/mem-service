# -*- coding: utf-8 -*-
"""ops/m515-*.sql run through psql (as on the cluster: -v ON_ERROR_STOP=1 -f -) against scratch databases named like
the real ones, with a minimal memories_1024 (id uuid, payload jsonb). Only metadata is involved; no memory text."""
import json
import os
import shutil
import subprocess

import psycopg
from psycopg.types.json import Jsonb

from conftest import PG, ROOT, recreate_db

FIX = os.path.join(ROOT, "ops", "m515-fix-expired-valid-to.sql")
ROLLBACK = os.path.join(ROOT, "ops", "m515-rollback-expired-valid-to.sql")
M1, M2 = "0062b727-c954-4ede-a82b-7b97d16e8218", "97df020e-13cb-4790-838b-8c89f2afca15"
S1 = "cd1c64bc-b382-4b18-bfe2-a30b0d970d3b"
OTHER = "11111111-2222-3333-4444-555555555555"  # a 4th, not approved expired row
OLD = ("2026-12-03T00:00:00+08:00", 1796227200)
NEW = ("2026-12-04T00:00:00+08:00", 1796313600)


def _payload(valid_to, ts, status="superseded"):
    return {"data": "x", "status": status, "status_reason": "expired", "expiration_date": "2026-12-03",
            "valid_from": "2026-12-03T15:32:12+08:00", "valid_from_ts": 1796283132,
            "valid_to": valid_to, "valid_to_ts": ts}


def _db(name, rows):
    recreate_db(name)
    with psycopg.connect(dbname=name, autocommit=True, **PG) as c:
        c.execute("CREATE TABLE memories_1024 (id uuid PRIMARY KEY, vector text, payload jsonb)")
        for mid, pl in rows.items():
            c.execute("INSERT INTO memories_1024 (id, payload) VALUES (%s, %s)", (mid, Jsonb(pl)))


def _state(name):
    with psycopg.connect(dbname=name, autocommit=True, **PG) as c:
        rows = {str(r[0]): (r[1]["valid_to"], r[1]["valid_to_ts"])
                for r in c.execute("SELECT id, payload FROM memories_1024").fetchall()}
        backup = c.execute("SELECT to_regclass('m515_valid_to_backup') IS NOT NULL").fetchone()[0]
    return rows, backup


def _psql(name, path):
    assert shutil.which("psql"), "psql is needed for the ops SQL tests"
    env = dict(os.environ, PGHOST=PG["host"], PGPORT=str(PG["port"]), PGUSER=PG["user"], PGPASSWORD=PG["password"])
    with open(path, "rb") as f:
        p = subprocess.run(["psql", "-X", "-d", name, "-v", "ON_ERROR_STOP=1", "-f", "-"], stdin=f, env=env,
                           capture_output=True, text=True, timeout=60)
    return p.returncode, p.stdout + p.stderr


def test_fix_changes_exactly_the_approved_rows_and_rolls_back():
    _db("mem0_mouse", {M1: _payload(*OLD), M2: _payload(*OLD), OTHER: _payload(*OLD)})
    rc, out = _psql("mem0_mouse", FIX)
    assert rc == 0, out
    rows, backup = _state("mem0_mouse")
    assert backup and rows[M1] == NEW and rows[M2] == NEW
    assert rows[OTHER] == OLD  # not approved: untouched even though it matches the old pattern
    # second run: backup table exists -> stops, nothing changes
    rc, out = _psql("mem0_mouse", FIX)
    assert rc != 0 and "already exists" in out, out
    assert _state("mem0_mouse")[0] == rows
    # rollback restores the old values
    rc, out = _psql("mem0_mouse", ROLLBACK)
    assert rc == 0, out
    rows, backup = _state("mem0_mouse")
    assert rows[M1] == OLD and rows[M2] == OLD and rows[OTHER] == OLD and backup


def test_fix_stops_when_an_approved_row_changed():
    changed = ("2026-12-03T09:00:00+08:00", 1796259600)
    _db("mem0_mouse", {M1: _payload(*OLD), M2: _payload(*changed)})
    rc, out = _psql("mem0_mouse", FIX)
    assert rc != 0 and "only 1 still carry" in out, out
    rows, backup = _state("mem0_mouse")
    assert rows == {M1: OLD, M2: changed} and not backup


def test_fix_stops_on_a_database_without_approved_rows():
    _db("mem0_dafeiyu", {OTHER: _payload(*OLD)})
    rc, out = _psql("mem0_dafeiyu", FIX)
    assert rc != 0 and "no approved rows" in out, out
    rows, backup = _state("mem0_dafeiyu")
    assert rows == {OTHER: OLD} and not backup


def test_fix_on_sakura_touches_only_its_row():
    _db("mem0_sakura", {S1: _payload(*OLD), M1: _payload(*OLD)})  # M1 is approved for mem0_mouse, not here
    rc, out = _psql("mem0_sakura", FIX)
    assert rc == 0, out
    rows, _ = _state("mem0_sakura")
    assert rows == {S1: NEW, M1: OLD}


def test_rollback_stops_when_a_fixed_row_changed_since():
    _db("mem0_mouse", {M1: _payload(*OLD), M2: _payload(*OLD)})
    assert _psql("mem0_mouse", FIX)[0] == 0
    later = ("2026-12-05T10:00:00+08:00", 1796436000)
    with psycopg.connect(dbname="mem0_mouse", autocommit=True, **PG) as c:
        c.execute("UPDATE memories_1024 SET payload = payload || %s WHERE id = %s",
                  (Jsonb({"valid_to": later[0], "valid_to_ts": later[1]}), M2))
    rc, out = _psql("mem0_mouse", ROLLBACK)
    assert rc != 0 and "nothing restored" in out, out
    rows, _ = _state("mem0_mouse")
    assert rows == {M1: NEW, M2: later}


def test_scripts_do_not_select_memory_text():
    for path in (FIX, ROLLBACK):
        sql = "\n".join(l for l in open(path, encoding="utf-8").read().splitlines() if not l.lstrip().startswith("--"))
        assert "'data'" not in sql and "->> 'data'" not in sql and json.dumps("data") not in sql
