-- M-515 one-off data fix. Run only when the Owner has approved it, AFTER mem-gw with the expiry_end fix is deployed.
--
-- The old expiry sweep wrote valid_to = the expires_on day's 00:00 +08:00; the fixed sweep writes the next day's
-- 00:00 +08:00. This changes EXACTLY the rows listed in `approved` below (fixed IDs and old values, counted read-only
-- on 2026-12-04): mem0_mouse 2, mem0_sakura 1 (mem0_dafeiyu / mem0_poc have none and are not run).
-- Only the metadata keys valid_to / valid_to_ts change; memory text, vectors and all other keys are untouched.
-- Memory text is never read.
--
-- Run once per database, as postgres:
--   psql -U postgres -d mem0_mouse  -v ON_ERROR_STOP=1 -f m515-fix-expired-valid-to.sql
--   psql -U postgres -d mem0_sakura -v ON_ERROR_STOP=1 -f m515-fix-expired-valid-to.sql
--
-- Stops and rolls back the whole transaction (nothing changed, no backup table left) when:
--   - this database has no approved rows (wrong database);
--   - any approved row is missing, is not status=superseded / status_reason=expired, or its valid_to / valid_to_ts
--     differ from the approved old values (changed since approval);
--   - m515_valid_to_backup already exists (second run);
--   - the UPDATE (which repeats the old-value conditions) does not change exactly the approved number of rows;
--   - after the update, the rows do not carry exactly the new values.
-- The approved rows are locked (SELECT ... FOR UPDATE) before they are checked, so no other transaction can change
-- them between the check and the update; Mem0 writes to these rows wait until this transaction ends (milliseconds).
-- Backup: table m515_valid_to_backup in the same database (id, old valid_to, old valid_to_ts).
--
-- Rollback: see m515-rollback-expired-valid-to.sql (restores only rows that still carry the new values).

BEGIN;

CREATE TEMP TABLE approved (db text, id uuid, old_valid_to text, old_ts bigint, new_valid_to text, new_ts bigint)
    ON COMMIT DROP;
INSERT INTO approved VALUES
    ('mem0_mouse',  '0062b727-c954-4ede-a82b-7b97d16e8218', '2026-12-03T00:00:00+08:00', 1796227200,
                                                            '2026-12-04T00:00:00+08:00', 1796313600),
    ('mem0_mouse',  '97df020e-13cb-4790-838b-8c89f2afca15', '2026-12-03T00:00:00+08:00', 1796227200,
                                                            '2026-12-04T00:00:00+08:00', 1796313600),
    ('mem0_sakura', 'cd1c64bc-b382-4b18-bfe2-a30b0d970d3b', '2026-12-03T00:00:00+08:00', 1796227200,
                                                            '2026-12-04T00:00:00+08:00', 1796313600);
DELETE FROM approved WHERE db <> current_database();

-- lock the target rows for the rest of the transaction before reading their values
SELECT m.id FROM memories_1024 m JOIN approved a ON a.id = m.id ORDER BY m.id FOR UPDATE OF m;

CREATE TABLE m515_valid_to_backup AS
SELECT m.id,
       m.payload -> 'valid_to'    AS valid_to,
       m.payload -> 'valid_to_ts' AS valid_to_ts,
       now()                      AS backed_up_at
FROM memories_1024 m
JOIN approved a ON a.id = m.id
WHERE m.payload ->> 'status' = 'superseded'
  AND m.payload ->> 'status_reason' = 'expired'
  AND m.payload ->> 'valid_to' = a.old_valid_to
  AND (m.payload ->> 'valid_to_ts')::bigint = a.old_ts;

DO $$
DECLARE n_approved int; n_match int;
BEGIN
  SELECT count(*) INTO n_approved FROM approved;
  SELECT count(*) INTO n_match FROM m515_valid_to_backup;
  IF n_approved = 0 THEN
    RAISE EXCEPTION 'M-515: database % has no approved rows', current_database();
  END IF;
  IF n_match <> n_approved THEN
    RAISE EXCEPTION 'M-515: % approved rows, only % still carry the approved old values; nothing changed',
      n_approved, n_match;
  END IF;
  RAISE NOTICE 'M-515: % rows match the approved old values', n_match;
END $$;

DO $$
DECLARE n_updated int; n_approved int;
BEGIN
  SELECT count(*) INTO n_approved FROM approved;
  UPDATE memories_1024 m
  SET payload = m.payload || jsonb_build_object('valid_to', a.new_valid_to, 'valid_to_ts', a.new_ts)
  FROM approved a, m515_valid_to_backup b
  WHERE m.id = a.id AND m.id = b.id
    AND m.payload ->> 'status' = 'superseded'
    AND m.payload ->> 'status_reason' = 'expired'
    AND m.payload ->> 'valid_to' = a.old_valid_to
    AND (m.payload ->> 'valid_to_ts')::bigint = a.old_ts;
  GET DIAGNOSTICS n_updated = ROW_COUNT;
  IF n_updated <> n_approved THEN
    RAISE EXCEPTION 'M-515: UPDATE changed % rows, % approved; rolled back', n_updated, n_approved;
  END IF;
END $$;

DO $$
DECLARE n_ok int; n_approved int;
BEGIN
  SELECT count(*) INTO n_approved FROM approved;
  SELECT count(*) INTO n_ok FROM memories_1024 m JOIN approved a ON a.id = m.id
   WHERE m.payload ->> 'valid_to' = a.new_valid_to AND (m.payload ->> 'valid_to_ts')::bigint = a.new_ts;
  IF n_ok <> n_approved THEN
    RAISE EXCEPTION 'M-515: after the update only % of % rows carry the new values; rolled back', n_ok, n_approved;
  END IF;
END $$;

SELECT m.id, b.valid_to AS old_valid_to, m.payload ->> 'valid_to' AS new_valid_to,
       m.payload ->> 'valid_to_ts' AS new_valid_to_ts, m.payload ->> 'valid_from' AS valid_from
FROM memories_1024 m JOIN m515_valid_to_backup b ON m.id = b.id
ORDER BY m.id;

COMMIT;
