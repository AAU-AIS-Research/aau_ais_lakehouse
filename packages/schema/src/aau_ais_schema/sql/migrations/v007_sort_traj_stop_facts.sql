--------------------------------------------------------------------------------
-- Sort the trajectory and stop facts by day, then vessel. DuckLake sorts on
-- insert and when compaction merges or rewrites files, so the row groups stay
-- narrow in start_date_id whatever order the days are loaded in, and date
-- filters (and per-vessel lookups within a day range) can skip row groups.
-- Applies to new writes and compactions only.
--------------------------------------------------------------------------------
ALTER TABLE lakehouse.fact.ais_traj_fact SET SORTED BY (start_date_id, vessel_id);
ALTER TABLE lakehouse.fact.ais_stop_fact SET SORTED BY (start_date_id, vessel_id);
