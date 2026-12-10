-- Origin-destination (OD) macros over the trajectory grid fact (v005).
-- Moved from ukc (packages/datahub/src/ukc_datahub/templates/od/macros.sql).
-- Every statement is CREATE OR REPLACE, so this migration can be rerun.

-- Entry date and time ids (YYYYMMDD, HHMMSS) -> seconds since the epoch, for durations
CREATE OR REPLACE MACRO ais.main.od_entry_epoch(date_id, time_id) AS
    epoch(make_timestamp(
        (date_id // 10000)::BIGINT, (date_id // 100 % 100)::BIGINT, (date_id % 100)::BIGINT,
        (time_id // 10000)::BIGINT, (time_id // 100 % 100)::BIGINT, (time_id % 100)::DOUBLE
    ))::BIGINT;

-- Core: vessels/trajectories going from one origin cell to each of a list of destination cells.
-- One scan of the fact table, however many destinations. One row per destination (0 if none).
--
-- Durations: a trajectory's duration is the shortest time, in seconds, between entering the
-- origin and entering the destination over the visit pairs that match the direction (always
-- positive, also for '<-'). The min/max/avg/median_duration_seconds columns summarise these
-- per-trajectory durations; NULL when no trajectory connects the cells.
CREATE OR REPLACE MACRO ais.main.od_vessel_counts(
    origin_cell,
    destination_cells,          -- list of cell ids, e.g. ['quadkey:12020113221101', ...]
    direction         := '->',  -- '->' : origin visited before destination
                                -- '<-' : destination visited before origin
                                -- '<->': both visited, in either order
    from_date_id      := NULL,  -- inclusive, e.g. 20260101
    to_date_id        := NULL,  -- inclusive, e.g. 20260131
    vessel_types      := NULL,  -- e.g. ['cargo', 'tanker']        (vessel_type_dim.vessel_type)
    transponder_types := NULL,  -- e.g. ['class a']                (transponder_type_dim.transponder_type)
    flag_nations      := NULL   -- e.g. ['DK', 'NO'] ISO alpha-2   (country_dim.alpha2)
) AS TABLE
WITH dest AS (
    SELECT DISTINCT unnest(destination_cells) AS destination_cell_id
    WHERE CASE WHEN direction IS NOT NULL AND direction IN ('->', '<-', '<->') THEN true
               ELSE error('direction must be ''->'', ''<-'' or ''<->'', got: '
                          || coalesce('''' || direction || '''', 'NULL')) END
),
cells AS (      -- resolve cell ids to keys first, so the fact scan filters on grid_cell_sk
    SELECT c.grid_cell_sk, c.grid_cell_id
    FROM ais.dim.grid_cell_dim AS c
    WHERE c.grid_cell_id = origin_cell
       OR c.grid_cell_id IN (SELECT destination_cell_id FROM dest)
),
visits AS (
    SELECT f.ais_traj_id, f.vessel_id, f.cell_seq, cells.grid_cell_id,
           ais.main.od_entry_epoch(f.entry_date_id, f.entry_time_id) AS entry_epoch
    FROM lakehouse.fact.ais_traj_grid_fact AS f
    JOIN cells USING (grid_cell_sk)
    JOIN ais.dim.traj_type_dim        AS tt USING (traj_type_id)
    JOIN ais.dim.vessel_type_dim      AS vt USING (vessel_type_id)
    JOIN ais.dim.transponder_type_dim AS pt USING (transponder_type_id)
    WHERE tt.traj_type = 'in motion'
      AND (from_date_id IS NULL OR f.entry_date_id >= from_date_id)
      AND (to_date_id   IS NULL OR f.entry_date_id <= to_date_id)
      AND (vessel_types      IS NULL OR list_contains(vessel_types, vt.vessel_type))
      AND (transponder_types IS NULL OR list_contains(transponder_types, pt.transponder_type))
),
od AS (
    SELECT d.grid_cell_id AS destination_cell_id, o.ais_traj_id, o.vessel_id,
           min(abs(d.entry_epoch - o.entry_epoch)) AS duration_seconds
    FROM visits AS o
    JOIN visits AS d
      ON d.ais_traj_id = o.ais_traj_id
    WHERE o.grid_cell_id = origin_cell
      AND d.grid_cell_id IN (SELECT destination_cell_id FROM dest)
      AND CASE direction
              WHEN '->'  THEN d.cell_seq > o.cell_seq
              WHEN '<-'  THEN d.cell_seq < o.cell_seq
              WHEN '<->' THEN d.cell_seq <> o.cell_seq
          END
    GROUP BY ALL
),
od_flag AS (
    SELECT od.*
    FROM od
    JOIN lakehouse.fact.ais_traj_fact AS tf USING (ais_traj_id)
    WHERE flag_nations IS NULL OR list_contains(flag_nations, tf.alpha2)
)
SELECT
    origin_cell                         AS origin_cell_id,
    dest.destination_cell_id,
    count(DISTINCT od_flag.vessel_id)   AS no_vessels,
    count(DISTINCT od_flag.ais_traj_id) AS no_trajectories,
    min(od_flag.duration_seconds)                     AS min_duration_seconds,
    max(od_flag.duration_seconds)                     AS max_duration_seconds,
    avg(od_flag.duration_seconds)::DOUBLE             AS avg_duration_seconds,
    median(od_flag.duration_seconds::DOUBLE)::DOUBLE  AS median_duration_seconds
FROM dest
LEFT JOIN od_flag USING (destination_cell_id)
GROUP BY ALL;

-- One origin, one destination: thin wrapper around od_vessel_counts.
CREATE OR REPLACE MACRO ais.main.od_vessel_count(
    origin_cell,
    destination_cell,
    direction         := '->',
    from_date_id      := NULL,
    to_date_id        := NULL,
    vessel_types      := NULL,
    transponder_types := NULL,
    flag_nations      := NULL
) AS TABLE
SELECT *
FROM ais.main.od_vessel_counts(
    origin_cell, [destination_cell],
    direction         := direction,
    from_date_id      := from_date_id,
    to_date_id        := to_date_id,
    vessel_types      := vessel_types,
    transponder_types := transponder_types,
    flag_nations      := flag_nations
);

-- Quadkey 'quadkey:<digits>' -> tile coordinates {x, y, z}
CREATE OR REPLACE MACRO ais.main.quadkey_to_tile(cell_id) AS {
    'x': list_sum([((ord(cell_id[8 + i]) - 48) & 1)::BIGINT
                   << (length(cell_id) - 8 - i) FOR i IN range(1, length(cell_id) - 7)])::BIGINT,
    'y': list_sum([(((ord(cell_id[8 + i]) - 48) >> 1) & 1)::BIGINT
                   << (length(cell_id) - 8 - i) FOR i IN range(1, length(cell_id) - 7)])::BIGINT,
    'z': CASE WHEN starts_with(cell_id, 'quadkey:') THEN length(cell_id) - 8
              ELSE error('not a quadkey cell id: ' || cell_id) END
};

-- Tile coordinates -> 'quadkey:<digits>'
CREATE OR REPLACE MACRO ais.main.tile_to_quadkey(x, y, z) AS
    'quadkey:' || array_to_string(
        [chr(48 + ((x >> (z - i)) & 1)::INTEGER + 2 * ((y >> (z - i)) & 1)::INTEGER) FOR i IN range(1, z + 1)],
        ''
    );

-- Cells in rings 1..rings around a quadkey cell (same level), with their ring number
CREATE OR REPLACE MACRO ais.main.quadkey_rings(cell_id, rings) AS TABLE
WITH t AS (SELECT ais.main.quadkey_to_tile(cell_id) AS tile)
SELECT
    greatest(abs(dx), abs(dy))::INTEGER                             AS ring,
    ais.main.tile_to_quadkey(tile.x + dx, tile.y + dy, tile.z)      AS grid_cell_id
FROM t,
     range(-rings, rings + 1) AS rx(dx),
     range(-rings, rings + 1) AS ry(dy)
WHERE (dx, dy) <> (0, 0)
  AND tile.x + dx BETWEEN 0 AND (1::BIGINT << tile.z) - 1   -- stay on the map
  AND tile.y + dy BETWEEN 0 AND (1::BIGINT << tile.z) - 1;

-- OD counts from one origin cell to every neighbour in rings 1..rings (one fact scan)
CREATE OR REPLACE MACRO ais.main.od_vessel_count_rings(
    origin_cell,
    rings             := 1,
    direction         := '->',  -- '->' centre to neighbours, '<-' neighbours to centre, '<->' either
    from_date_id      := NULL,
    to_date_id        := NULL,
    vessel_types      := NULL,
    transponder_types := NULL,
    flag_nations      := NULL
) AS TABLE
SELECT n.ring, od.*
FROM ais.main.quadkey_rings(origin_cell, rings) AS n
JOIN ais.main.od_vessel_counts(
         origin_cell,
         (SELECT list(grid_cell_id) FROM ais.main.quadkey_rings(origin_cell, rings)),
         direction         := direction,
         from_date_id      := from_date_id,
         to_date_id        := to_date_id,
         vessel_types      := vessel_types,
         transponder_types := transponder_types,
         flag_nations      := flag_nations
     ) AS od
  ON od.destination_cell_id = n.grid_cell_id
ORDER BY n.ring, od.no_vessels DESC, od.destination_cell_id;

-- Corridor between two cells: every cell the connecting trajectories pass through,
-- with the vessels/trajectories that pass through it on their way.
--
-- A passage is two consecutive visits of a trajectory to the origin or destination
-- cell (other cells ignored) in the requested order: origin then destination for
-- '->', destination then origin for '<-', either for '<->'. The corridor is every
-- cell visited from the start to the end of a passage, both ends included. So a
-- trajectory is in the corridor exactly when od_vessel_count counts it, and the
-- origin and destination rows carry od_vessel_count's counts. A trajectory going
-- back and forth contributes each passage; detours after reaching the destination
-- and before returning to the origin are not part of the corridor.
-- A cell's duration for a trajectory is the shortest time, in seconds, between entering
-- the origin and entering the cell within one of the trajectory's passages (always
-- positive): the time to reach the cell for '->', the time left to the origin for '<-'.
-- So the origin row's durations are 0 and the destination row's match od_vessel_count.
-- Exception: when origin and destination are the same cell its one row is the origin, 0.
-- The min/max/avg/median_duration_seconds columns summarise the trajectories' durations.
-- Rows are ordered by vessel count, highest first.
CREATE OR REPLACE MACRO ais.main.od_vessel_corridor(
    origin_cell,
    destination_cell,
    direction         := '->',
    from_date_id      := NULL,
    to_date_id        := NULL,
    vessel_types      := NULL,
    transponder_types := NULL,
    flag_nations      := NULL
) AS TABLE
WITH args AS (
    SELECT CASE WHEN direction IS NOT NULL AND direction IN ('->', '<-', '<->') THEN direction
                ELSE error('direction must be ''->'', ''<-'' or ''<->'', got: '
                           || coalesce('''' || direction || '''', 'NULL')) END AS direction
),
ends AS (       -- resolve cell ids to keys first, so the fact scan filters on grid_cell_sk
    SELECT c.grid_cell_sk,
           c.grid_cell_id = origin_cell      AS is_origin,
           c.grid_cell_id = destination_cell AS is_destination
    FROM ais.dim.grid_cell_dim AS c
    WHERE c.grid_cell_id IN (origin_cell, destination_cell)
),
end_visits AS (  -- visits to the two cells, each with the trajectory's next such visit
    SELECT f.ais_traj_id, f.vessel_id, f.grid_type_id, f.cell_seq,
           e.is_origin, e.is_destination,
           ais.main.od_entry_epoch(f.entry_date_id, f.entry_time_id) AS entry_epoch,
           lead(f.cell_seq)       OVER w AS next_seq,
           lead(ais.main.od_entry_epoch(f.entry_date_id, f.entry_time_id)) OVER w AS next_entry_epoch,
           lead(e.is_origin)      OVER w AS next_is_origin,
           lead(e.is_destination) OVER w AS next_is_destination
    FROM lakehouse.fact.ais_traj_grid_fact AS f
    JOIN ends AS e USING (grid_cell_sk)
    JOIN ais.dim.traj_type_dim        AS tt USING (traj_type_id)
    JOIN ais.dim.vessel_type_dim      AS vt USING (vessel_type_id)
    JOIN ais.dim.transponder_type_dim AS pt USING (transponder_type_id)
    WHERE tt.traj_type = 'in motion'
      AND (from_date_id IS NULL OR f.entry_date_id >= from_date_id)
      AND (to_date_id   IS NULL OR f.entry_date_id <= to_date_id)
      AND (vessel_types      IS NULL OR list_contains(vessel_types, vt.vessel_type))
      AND (transponder_types IS NULL OR list_contains(transponder_types, pt.transponder_type))
    WINDOW w AS (PARTITION BY f.ais_traj_id, f.grid_type_id ORDER BY f.cell_seq)
),
passages AS (
    SELECT v.ais_traj_id, v.vessel_id, v.grid_type_id,
           v.cell_seq AS start_seq, v.next_seq AS end_seq,
           CASE WHEN v.is_origin AND v.next_is_destination THEN v.entry_epoch  -- origin first
                ELSE v.next_entry_epoch END AS origin_epoch
    FROM end_visits AS v
    JOIN lakehouse.fact.ais_traj_fact AS tf USING (ais_traj_id)
    CROSS JOIN args
    WHERE v.next_seq IS NOT NULL
      AND CASE args.direction
              WHEN '->'  THEN v.is_origin AND v.next_is_destination
              WHEN '<-'  THEN v.is_destination AND v.next_is_origin
              WHEN '<->' THEN (v.is_origin AND v.next_is_destination)
                           OR (v.is_destination AND v.next_is_origin)
          END
      AND (flag_nations IS NULL OR list_contains(flag_nations, tf.alpha2))
),
corridor AS (   -- second fact scan, limited to the passages' trajectories
    SELECT f.grid_cell_sk, p.ais_traj_id, p.vessel_id,
           abs(ais.main.od_entry_epoch(f.entry_date_id, f.entry_time_id) - p.origin_epoch)
               AS duration_seconds
    FROM lakehouse.fact.ais_traj_grid_fact AS f
    JOIN passages AS p
      ON f.ais_traj_id = p.ais_traj_id
     AND f.grid_type_id = p.grid_type_id
     AND f.cell_seq BETWEEN p.start_seq AND p.end_seq
    WHERE (from_date_id IS NULL OR f.entry_date_id >= from_date_id)
      AND (to_date_id   IS NULL OR f.entry_date_id <= to_date_id)
),
traj_cells AS (  -- one row per trajectory and cell, with its shortest duration
    SELECT grid_cell_sk, ais_traj_id, vessel_id, min(duration_seconds) AS duration_seconds
    FROM corridor
    GROUP BY ALL
)
SELECT
    origin_cell                            AS origin_cell_id,
    destination_cell                       AS destination_cell_id,
    c.grid_cell_id,
    count(DISTINCT t.vessel_id)            AS no_vessels,
    count(DISTINCT t.ais_traj_id)          AS no_trajectories,
    min(t.duration_seconds)                AS min_duration_seconds,
    max(t.duration_seconds)                AS max_duration_seconds,
    avg(t.duration_seconds)::DOUBLE        AS avg_duration_seconds,
    median(t.duration_seconds::DOUBLE)::DOUBLE AS median_duration_seconds
FROM traj_cells AS t
JOIN ais.dim.grid_cell_dim AS c USING (grid_cell_sk)
GROUP BY ALL
ORDER BY no_vessels DESC, c.grid_cell_id;
