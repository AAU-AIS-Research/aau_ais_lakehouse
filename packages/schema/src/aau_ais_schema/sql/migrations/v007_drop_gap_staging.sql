--------------------------------------------------------------------------------
-- Gaps are created from the trajectory and stop facts alone (see
-- aau_ais_traj.gap_update), so the cross-day gap staging table is not used.
--------------------------------------------------------------------------------
DROP TABLE IF EXISTS lakehouse.staging.cross_day_gap;
