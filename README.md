# mem-service

General-purpose long-term memory service: a pinned **Mem0** server plus **mem-gw**, an access layer in front of it.
Scope is always *consumer* (the using application / agent, Mem0 `agent_id`) + *subject* (whose memory, Mem0 `user_id`);
nothing here is specific to one assistant.

Design and decisions: Multica M-281 (deployment plan), M-276 (verification), M-212 (selection); k8s#224.
Cluster manifests live in `mouse9527/k8s` under `deployment/mem/`.

```
agent ─LiteLLM /mcp─(signed JWT)─> ai/mcp-router ─(x-mcp-router-caller, x-mem-consumer, x-mem-subject)─> mem-gw /mcp
system writer / admin ─service key─> mem-gw /v1/ingest, /v1/tools/*, /v1/admin/*
mem-gw ─> mem0 server (ClusterIP, admin key) ─> PostgreSQL (pgvector) + LiteLLM (chat / embedding)
mem-gw ─> PostgreSQL mem_gw (raw_message, outbox, memory_event)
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

**Identity**
- `/mcp`: only via mcp-router. `GW_BINDINGS` = `{"<LiteLLM user id>": {"consumer": "...", "subject": "..."}}`; all three
  headers must match. The tools have no consumer / subject argument. NetworkPolicy admits only mcp-router to this port.
- `/v1/*`: `Authorization: Bearer <service key>`; `GW_SERVICE_KEYS` holds sha256 hashes, scopes
  (`ingest` / `tools` / `admin`) and allowed consumers / subjects.

**Ops**: `/livez` (process), `/health` (PG), `/metrics` (Prometheus: outbox by status, oldest pending age, dead that
will not be re-driven, conflicts, deliveries, Mem0 errors). SIGTERM: stop claiming, finish in-flight, release leases.

**Export / import** (`python -m mem_gw export --out DIR [--consumer C --subject S]`, `import --src DIR`): reads Mem0's
vector table directly (its API caps at 1000 rows) plus `raw_message`, `memory_event`, `outbox`; JSONL + manifest with
sha256. Import uses infer=false and keeps all metadata; supersedes / superseded_by are remapped.

## Images

CI (`.github/workflows/ci.yml`): tests → build → content audit → push `sha-<short>` tags (mem0-server also
`up-f93aba4-sha-<short>`), no `latest`. Packages are public (Nexus pulls ghcr anonymously). Dependencies are
hash-locked; regenerate with the `lock` workflow and commit its artifact. Nothing is built or tested on a workstation.
