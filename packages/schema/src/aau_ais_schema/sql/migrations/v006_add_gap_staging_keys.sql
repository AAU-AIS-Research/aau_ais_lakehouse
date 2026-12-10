--------------------------------------------------------------------------------
-- The vessel and the track key of each track in the cross-day gap staging
-- table: gaps are grouped by vessel_id and reference their tracks by key.
-- Rows staged before this migration have null keys: rebuild the staging table.
--------------------------------------------------------------------------------
ALTER TABLE lakehouse.staging.cross_day_gap ADD COLUMN IF NOT EXISTS vessel_id UINTEGER;
ALTER TABLE lakehouse.staging.cross_day_gap ADD COLUMN IF NOT EXISTS ais_traj_id UINTEGER;
ALTER TABLE lakehouse.staging.cross_day_gap ADD COLUMN IF NOT EXISTS ais_stop_id UINTEGER;

COMMENT ON COLUMN lakehouse.staging.cross_day_gap.ais_traj_id IS 'Key of the track when it is a trajectory (mutually exclusive with ais_stop_id)';
COMMENT ON COLUMN lakehouse.staging.cross_day_gap.ais_stop_id IS 'Key of the track when it is a stop (mutually exclusive with ais_traj_id)';
