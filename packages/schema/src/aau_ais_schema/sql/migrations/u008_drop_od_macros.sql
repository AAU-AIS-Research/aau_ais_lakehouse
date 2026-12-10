-- Drop the OD macros, dependants first.
DROP MACRO TABLE IF EXISTS ais.main.od_vessel_corridor;
DROP MACRO TABLE IF EXISTS ais.main.od_vessel_count_rings;
DROP MACRO TABLE IF EXISTS ais.main.quadkey_rings;
DROP MACRO TABLE IF EXISTS ais.main.od_vessel_count;
DROP MACRO TABLE IF EXISTS ais.main.od_vessel_counts;
DROP MACRO IF EXISTS ais.main.tile_to_quadkey;
DROP MACRO IF EXISTS ais.main.quadkey_to_tile;
DROP MACRO IF EXISTS ais.main.od_entry_epoch;
