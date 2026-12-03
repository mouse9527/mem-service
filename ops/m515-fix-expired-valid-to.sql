-- M-515 one-off data fix (run only when the Owner has approved it, AFTER mem-gw with the expiry_end fix is deployed).
--
-- The old expiry sweep wrote valid_to = the expires_on day's 00:00 +08:00. The fixed sweep writes the next day's
-- 00:00 +08:00. This moves already-expired memories to the new value. Only the metadata keys valid_to / valid_to_ts
-- change; memory text, vectors and all other keys are untouched. Memory text is never read.
--
-- Run once per Mem0 database that has affected rows (2026-12-04 count: mem0_mouse 2, mem0_sakura 1,
-- mem0_dafeiyu 0, mem0_poc 0):
--   psql -U postgres -d mem0_<instance> -v ON_ERROR_STOP=1 -f m515-fix-expired-valid-to.sql
--
-- Backup: table m515_valid_to_backup in the same database holds each changed row's id and old valid_to / valid_to_ts.
-- CREATE TABLE fails if it already exists, so a second run stops before touching anything (the backup is kept).
-- Rows that would need valid_to clamped to valid_from (expires_on before the write day) are left alone.
--
-- Rollback (same database):
--   BEGIN;
--   UPDATE memories_1024 m SET payload = m.payload || jsonb_build_object('valid_to', b.valid_to, 'valid_to_ts', b.valid_to_ts)
--     FROM m515_valid_to_backup b WHERE m.id = b.id;
--   COMMIT;
-- Drop the backup table only when the Owner has accepted the fix:  DROP TABLE m515_valid_to_backup;

BEGIN;

CREATE TABLE m515_valid_to_backup AS
SELECT id,
       payload -> 'valid_to'    AS valid_to,
       payload -> 'valid_to_ts' AS valid_to_ts,
       now()                    AS backed_up_at
FROM memories_1024
WHERE payload ->> 'status_reason' = 'expired'
  AND payload ? 'expiration_date'
  AND (payload ->> 'valid_to_ts')::bigint
      < extract(epoch FROM (((payload ->> 'expiration_date')::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai'))::bigint
  AND (payload ->> 'valid_from_ts')::bigint
      <= extract(epoch FROM (((payload ->> 'expiration_date')::date + 1)::timestamp AT TIME ZONE 'Asia/Shanghai'))::bigint;

SELECT count(*) AS to_fix FROM m515_valid_to_backup;

UPDATE memories_1024 m
SET payload = m.payload || jsonb_build_object(
        'valid_to', to_char((m.payload ->> 'expiration_date')::date + 1, 'YYYY-MM-DD') || 'T00:00:00+08:00',
        'valid_to_ts', extract(epoch FROM (((m.payload ->> 'expiration_date')::date + 1)::timestamp
                                           AT TIME ZONE 'Asia/Shanghai'))::bigint)
FROM m515_valid_to_backup b
WHERE m.id = b.id;

SELECT m.id, m.payload ->> 'expiration_date' AS expires_on, b.valid_to AS old_valid_to,
       m.payload ->> 'valid_to' AS new_valid_to, m.payload ->> 'valid_from' AS valid_from
FROM memories_1024 m JOIN m515_valid_to_backup b ON m.id = b.id
ORDER BY m.id;

COMMIT;
