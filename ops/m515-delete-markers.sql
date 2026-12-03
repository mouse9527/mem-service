-- M-515 B (Owner 2026-12-04 09:3x): delete the two M-465 acceptance markers, nothing else.
--   mem0_mouse  0062b727-c954-4ede-a82b-7b97d16e8218  (text starts with M465-ACC-12031532-M)
--   mem0_sakura cd1c64bc-b382-4b18-bfe2-a30b0d970d3b  (text starts with M465-ACC-12031532-S)
-- mouse 97df020e-... is NOT touched (left for a separate Owner decision). No other memory is read or changed; the
-- marker text is only compared with its prefix, never printed.
--
-- Run once per database, as postgres:
--   psql -U postgres -d mem0_mouse  -v ON_ERROR_STOP=1 -f m515-delete-markers.sql
--   psql -U postgres -d mem0_sakura -v ON_ERROR_STOP=1 -f m515-delete-markers.sql
--
-- The row is locked first (SELECT ... FOR UPDATE), then checked: id, user_id, agent_id, status = superseded,
-- status_reason = expired, text prefix. It is copied in full (all columns) into m515_deleted_markers_backup in the
-- same database, then deleted with the same conditions repeated; exactly one row must be deleted and it must be gone
-- afterwards. Anything else - wrong database, row missing or not matching, backup table already there (second run),
-- delete count not 1 - raises and rolls the whole transaction back: nothing deleted, no backup table left.
--
-- Rollback: m515-restore-markers.sql (re-inserts the backed-up row if it is not there).
-- Drop the backup table only when the Owner has accepted the outcome:  DROP TABLE m515_deleted_markers_backup;

BEGIN;

CREATE TEMP TABLE approved (db text, id uuid, user_id text, agent_id text, prefix text) ON COMMIT DROP;
INSERT INTO approved VALUES
    ('mem0_mouse',  '0062b727-c954-4ede-a82b-7b97d16e8218', 'mouse',  'mouse',  'M465-ACC-12031532-M'),
    ('mem0_sakura', 'cd1c64bc-b382-4b18-bfe2-a30b0d970d3b', 'sakura', 'sakura', 'M465-ACC-12031532-S');
DELETE FROM approved WHERE db <> current_database();

-- lock the target row for the rest of the transaction before checking it
SELECT m.id FROM memories_1024 m JOIN approved a ON a.id = m.id ORDER BY m.id FOR UPDATE OF m;

CREATE TABLE m515_deleted_markers_backup AS
SELECT m.*, now() AS backed_up_at
FROM memories_1024 m
JOIN approved a ON a.id = m.id
WHERE m.payload ->> 'user_id' = a.user_id
  AND m.payload ->> 'agent_id' = a.agent_id
  AND m.payload ->> 'status' = 'superseded'
  AND m.payload ->> 'status_reason' = 'expired'
  AND left(m.payload ->> 'data', length(a.prefix)) = a.prefix;

DO $$
DECLARE n_approved int; n_match int; n_deleted int;
BEGIN
  SELECT count(*) INTO n_approved FROM approved;
  SELECT count(*) INTO n_match FROM m515_deleted_markers_backup;
  IF n_approved = 0 THEN
    RAISE EXCEPTION 'M-515: database % has no approved marker', current_database();
  END IF;
  IF n_match <> n_approved THEN
    RAISE EXCEPTION 'M-515: % approved markers, % match id / scope / status / prefix; nothing deleted', n_approved, n_match;
  END IF;
  DELETE FROM memories_1024 m
  USING approved a, m515_deleted_markers_backup b
  WHERE m.id = a.id AND m.id = b.id
    AND m.payload ->> 'user_id' = a.user_id
    AND m.payload ->> 'agent_id' = a.agent_id
    AND m.payload ->> 'status' = 'superseded'
    AND m.payload ->> 'status_reason' = 'expired'
    AND left(m.payload ->> 'data', length(a.prefix)) = a.prefix;
  GET DIAGNOSTICS n_deleted = ROW_COUNT;
  IF n_deleted <> n_approved THEN
    RAISE EXCEPTION 'M-515: DELETE removed % rows, % approved; rolled back', n_deleted, n_approved;
  END IF;
  IF EXISTS (SELECT 1 FROM memories_1024 m JOIN approved a ON a.id = m.id) THEN
    RAISE EXCEPTION 'M-515: an approved marker is still there after the delete; rolled back';
  END IF;
  RAISE NOTICE 'M-515: deleted % marker(s) from %', n_deleted, current_database();
END $$;

SELECT id, backed_up_at FROM m515_deleted_markers_backup ORDER BY id;

COMMIT;
