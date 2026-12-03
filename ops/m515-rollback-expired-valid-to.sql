-- M-515 rollback of m515-fix-expired-valid-to.sql. Run only when the Owner asks for it, or when acceptance of the
-- data fix fails (a fixed row does not read back valid_to = 2026-12-04T00:00:00+08:00, or `at` queries misbehave).
-- Rolling mem-gw itself back does NOT require this: the old sweep only touches active rows and never rewrites these.
--
--   psql -U postgres -d mem0_<mouse|sakura> -v ON_ERROR_STOP=1 -f m515-rollback-expired-valid-to.sql
--
-- Restores the old valid_to / valid_to_ts from m515_valid_to_backup, but only for rows that still carry the values the
-- fix wrote (2026-12-04T00:00:00+08:00 / 1796313600). If any backed-up row was changed since, it stops and rolls back
-- (nothing restored) so a later legitimate change is never overwritten. The rows are locked before the check, and
-- the UPDATE repeats the expected values and must change exactly the backed-up number of rows.
-- The backup table is kept; drop it separately once the Owner has accepted the outcome:
--   DROP TABLE m515_valid_to_backup;

BEGIN;

-- lock the backed-up rows before checking them, so nothing changes them between the check and the update
SELECT m.id FROM memories_1024 m JOIN m515_valid_to_backup b ON b.id = m.id ORDER BY m.id FOR UPDATE OF m;

DO $$
DECLARE n_backup int; n_still int;
BEGIN
  SELECT count(*) INTO n_backup FROM m515_valid_to_backup;
  SELECT count(*) INTO n_still FROM memories_1024 m JOIN m515_valid_to_backup b ON b.id = m.id
   WHERE m.payload ->> 'valid_to' = '2026-12-04T00:00:00+08:00' AND (m.payload ->> 'valid_to_ts')::bigint = 1796313600;
  IF n_backup = 0 OR n_still <> n_backup THEN
    RAISE EXCEPTION 'M-515 rollback: % backed-up rows, % still carry the fixed values; nothing restored', n_backup, n_still;
  END IF;
END $$;

DO $$
DECLARE n_updated int; n_backup int;
BEGIN
  SELECT count(*) INTO n_backup FROM m515_valid_to_backup;
  UPDATE memories_1024 m
  SET payload = m.payload || jsonb_build_object('valid_to', b.valid_to, 'valid_to_ts', b.valid_to_ts)
  FROM m515_valid_to_backup b
  WHERE m.id = b.id
    AND m.payload ->> 'valid_to' = '2026-12-04T00:00:00+08:00'
    AND (m.payload ->> 'valid_to_ts')::bigint = 1796313600;
  GET DIAGNOSTICS n_updated = ROW_COUNT;
  IF n_updated <> n_backup THEN
    RAISE EXCEPTION 'M-515 rollback: UPDATE changed % rows, % backed up; nothing restored', n_updated, n_backup;
  END IF;
END $$;

SELECT m.id, m.payload ->> 'valid_to' AS valid_to, m.payload ->> 'valid_to_ts' AS valid_to_ts
FROM memories_1024 m JOIN m515_valid_to_backup b ON m.id = b.id ORDER BY m.id;

COMMIT;
