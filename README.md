# mem-service

General-purpose long-term memory service: pinned **Mem0** servers plus **mem-gw**, one access layer in front of them.
Memory lives in physically separate **instances** (M-298): each has its own Mem0 server, its own PostgreSQL role and
databases (Mem0 vectors, Mem0 app, mem-gw's raw messages / outbox / events) and its own workers in mem-gw. Inside an
instance, scope is *consumer* (the using application / agent, Mem0 `agent_id`) + *subject* (whose memory, Mem0
`user_id`); nothing here is specific to one assistant.

Design and decisions: Multica M-281 (deployment plan), M-276 (verification), M-212 (selection); k8s#224.
Cluster manifests live in `mouse9527/k8s` under `deployment/mem/`.

```
agent ─LiteLLM /mcp─(signed JWT)─> ai/mcp-router ─(x-mcp-router-caller, x-mem-consumer, x-mem-subject)─> mem-gw /mcp
system writer / admin ─service key─> mem-gw /v1/ingest, /v1/tools/*, /v1/admin/*   (body / query: instance)
mem-gw ─instance i─> mem0-i server (ClusterIP, admin key) ─> PostgreSQL mem0_i (pgvector) + LiteLLM (chat / embedding)
mem-gw ─instance i─> PostgreSQL mem_gw_i (raw_message, outbox, memory_event)
```

| dir | what |
|---|---|
| `mem0-server/` | image `ghcr.io/mouse9527/mem0-server`: mem0ai/mem0 `f93aba4` `server/` + `mem0ai==2.2.1`, hash-locked |
| `mem-gw/` | image `ghcr.io/mouse9527/mem-gw`: stdlib HTTP server + psycopg 3 |
| `tests/` | pytest against PostgreSQL and a fake Mem0 (CI only) |

## mem-gw

**Tools** (MCP and REST): `memory_search` (default: valid memories only; `include_history`, `at`),
`memory_add`, `memory_update(id, new_text, reason=changed|mistaken)` — the old memory keeps its text and becomes
`superseded` / `retracted` with `valid_to`; the new text is a new `active` memory. The agent decides when to update;
Mem0's own extraction (`/v1/ingest`, infer=true) only adds.

**Writes never get lost**: every write is stored in `outbox` first (raw conversation in `raw_message` in the same
transaction), delivered to Mem0 by workers, strictly in order per (consumer, subject).
- retry: backoff `GW_BACKOFF` (10 s … 1 h), for `GW_RETRY_WINDOW_S` (24 h) after enqueue, then `dead`
- dead letters with a retryable error are re-driven every `GW_REDRIVE_EVERY_S` (30 min) for `GW_REDRIVE_FOR_S` (3 days);
  4xx-type errors die at once. `POST /v1/admin/redrive {"ids": [...], "force": true}` re-drives by hand
- an update whose target was changed meanwhile stops as `conflict` (never overwrites a later decision)
- each attempt is tagged; housekeeping deletes duplicates of the same outbox row that landed twice

**Read-your-writes**: `memory_search` lists the subject's queued / failed `memory_add` / `memory_update` under `pending`
(and marks hits with `pending_change`), also when Mem0 is down — the next scheduled run sees what was just written.

**Time**: `valid_from` / `created_at` = conversation time (`occurred_at`), not import time. Mem0 OSS rejects
`timestamp`, so `GW_OBS_DATE_MODE` decides how the conversation time reaches the extraction prompt: `prefix`
(`[对话时间 …]` before each message), `prompt` (add()'s custom-instruction parameter), `both`.

**Same-write siblings** (`GW_SIBLINGS=1`): a hit carries up to 3 other active memories extracted from the same write
(`related`), because Mem0 splits one multi-turn fact into several memories.

**Instances** (`GW_INSTANCES`, see `config.py`): `{"<name>": {"m0_url", "m0_db", "m0_table", "gw_db", "pg_user",
"secret_dir" (files `pg-password`, `mem0-admin-key`), "workers"}}`. Two instances may not share a database or a Mem0.
Each instance starts on its own: schema creation is retried in the background while its database is away, it has its own
worker pool, retries, dead letters and housekeeping, so a hanging Mem0 or a missing database stalls only that instance.
Without `GW_INSTANCES` there is one instance built from `M0_URL` / `M0_DB` / `GW_DB` / `PG_USER` / ... (CronJobs use this).

**Identity**
- `/mcp`: only via mcp-router. `GW_BINDINGS` = `{"<LiteLLM user id>": {"consumer": "...", "subject": "...",
  "instance": "..."}}`; all three headers must match, the binding decides the instance (may be left out only when there
  is one instance). The tools have no consumer / subject / instance argument. NetworkPolicy admits only mcp-router.
  Discovery (M-299): a verified caller the router sends **without** consumer / subject (its catch-all `/memory/mcp`
  route for unbound callers) may `initialize` (instructions say memory is not enabled) / `ping` / `tools/list`;
  `tools/call` returns `isError` with `code: not_enabled` before any instance, Mem0 or outbox is touched
  (`mem_gw_mcp_unbound_total{method}`). Only one of the two scope headers -> 401; a pair that does not match the
  binding -> 403.
- `/v1/*`: `Authorization: Bearer <service key>`; `GW_SERVICE_KEYS` holds sha256 hashes, scopes
  (`ingest` / `tools` / `admin`), allowed `instances` (default all) and consumers / subjects. Requests name the
  `instance` (required when there are several).

**Ops**: `/livez` (process), `/health` (process + per-instance readiness; never fails because of one instance),
`/metrics` (Prometheus, label `mem_instance`: `mem_gw_instance_up`, outbox by status, oldest pending age, dead that
will not be re-driven, conflicts, deliveries, Mem0 errors; `mem_gw_up` = every instance answered). SIGTERM: stop
claiming, finish in-flight, release leases.

**Export / import / verify** (`python -m mem_gw export --instance I --out DIR [--consumer C --subject S]`,
`import --instance I --src DIR`, `verify --instance I --src DIR`): export reads Mem0's vector table directly (its API
caps at 1000 rows) plus `raw_message`, `memory_event`, `outbox`; JSONL + manifest with sha256. Import (into an instance
that has none of the rows yet) uses infer=false and keeps all metadata, remaps supersedes / superseded_by, restores
`raw_message` with the same ids (raw_ref stays valid) and `memory_event` with remapped memory ids. Verify compares every
memory field, the supersedes chain, raw messages and events, and reports rows that are not from the export; exit 1 on
any difference.

## Images

CI (`.github/workflows/ci.yml`): tests → build → content audit → push `sha-<short>` tags (mem0-server also
`up-f93aba4-sha-<short>`), no `latest`. Packages are public (Nexus pulls ghcr anonymously). Dependencies are
hash-locked; regenerate with the `lock` workflow and commit its artifact. Nothing is built or tested on a workstation.
