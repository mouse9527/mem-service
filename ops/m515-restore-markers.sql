-- M-515 rollback of m515-delete-markers.sql: put the deleted marker back exactly as it was (all columns, from
-- m515_deleted_markers_backup). Run only when the Owner asks for it, or when the delete's acceptance fails.
--
--   psql -U postgres -d mem0_<mouse|sakura> -v ON_ERROR_STOP=1 -f m515-restore-markers.sql
--
-- Stops and rolls back (nothing inserted) when the backup table is missing or empty, or when a row with the same id
-- already exists (restored before, or re-created). The backup table is kept.

BEGIN;

DO $$
DECLARE n_backup int; n_present int; n_inserted int;
BEGIN
  IF to_regclass('m515_deleted_markers_backup') IS NULL THEN
    RAISE EXCEPTION 'M-515 restore: no m515_deleted_markers_backup in %', current_database();
  END IF;
  SELECT count(*) INTO n_backup FROM m515_deleted_markers_backup;
  SELECT count(*) INTO n_present FROM memories_1024 m JOIN m515_deleted_markers_backup b ON b.id = m.id;
  IF n_backup = 0 OR n_present <> 0 THEN
    RAISE EXCEPTION 'M-515 restore: % backed-up rows, % already present; nothing restored', n_backup, n_present;
  END IF;
  -- every column of memories_1024, in table order, taken from the backup (which has one extra: backed_up_at)
  EXECUTE (
    SELECT format('INSERT INTO memories_1024 (%1$s) SELECT %1$s FROM m515_deleted_markers_backup',
                  string_agg(quote_ident(attname), ', ' ORDER BY attnum))
    FROM pg_attribute WHERE attrelid = 'memories_1024'::regclass AND attnum > 0 AND NOT attisdropped);
  GET DIAGNOSTICS n_inserted = ROW_COUNT;
  IF n_inserted <> n_backup THEN
    RAISE EXCEPTION 'M-515 restore: inserted % rows, % backed up; rolled back', n_inserted, n_backup;
  END IF;
  RAISE NOTICE 'M-515: restored % marker(s) into %', n_inserted, current_database();
END $$;

SELECT m.id FROM memories_1024 m JOIN m515_deleted_markers_backup b ON b.id = m.id ORDER BY m.id;

COMMIT;
