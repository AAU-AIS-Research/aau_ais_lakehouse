--------------------------------------------------------------------------------------
--#region Dimensions (native DuckDB catalog: ais.dim)
--------------------------------------------------------------------------------------
-- Grid type dimension
-- One row per grid system/definition, e.g. quadkey/MVT, H3 or a regular square grid.
CREATE SEQUENCE IF NOT EXISTS dim.grid_type_dim_grid_type_id_seq START WITH 1 MAXVALUE 65_535;

CREATE TABLE IF NOT EXISTS dim.grid_type_dim(
    grid_type_id    USMALLINT   PRIMARY KEY DEFAULT nextval('dim.grid_type_dim_grid_type_id_seq'),
    grid_type       VARCHAR(50) NOT NULL UNIQUE,
    description     VARCHAR(250),
    cell_id_format  VARCHAR(100),
    min_level       USMALLINT,
    max_level       USMALLINT,
    is_hierarchical BOOLEAN     NOT NULL DEFAULT false
);

INSERT INTO dim.grid_type_dim(
    grid_type,
    description,
    cell_id_format,
    min_level,
    max_level,
    is_hierarchical
)
VALUES
    ('quadkey', 'Web Mercator quadkey/MVT tile', 'quadkey:<quadkey>', 0, 32, true),
    ('h3', 'Uber H3 hexagonal grid', 'h3:<index hex>', 0, 15, true),
    ('square', 'Regular square/rectangular grid', 'square:<x>:<y>', 0, null, false)
ON CONFLICT (grid_type) DO NOTHING;

COMMENT ON COLUMN dim.grid_type_dim.grid_type_id IS
    'Surrogate key for the grid system/definition';
COMMENT ON COLUMN dim.grid_type_dim.grid_type IS
    'Unique grid type name, e.g. quadkey, h3 or square';
COMMENT ON COLUMN dim.grid_type_dim.description IS
    'Human-readable description of the grid system/definition';
COMMENT ON COLUMN dim.grid_type_dim.cell_id_format IS
    'Canonical, globally unique format of grid_cell_dim.grid_cell_id for this type';
COMMENT ON COLUMN dim.grid_type_dim.min_level IS
    'Minimum supported level/resolution/zoom, if the grid defines one';
COMMENT ON COLUMN dim.grid_type_dim.max_level IS
    'Maximum supported level/resolution/zoom, if the grid defines one';
COMMENT ON COLUMN dim.grid_type_dim.is_hierarchical IS
    'True when cells can be related through parent_grid_cell_sk';

-- Grid cell dimension
-- One row per cell in any registered grid type. The grid type is carried by the
-- fact (grid_type_id) for pruning, so grid_cell_id must be unique across grid
-- types at the same grid_level; prefix it with the grid type if native IDs can
-- collide.
CREATE SEQUENCE IF NOT EXISTS dim.grid_cell_dim_grid_cell_sk_seq START WITH 1 MAXVALUE 9_223_372_036_854_775_807;

CREATE TABLE IF NOT EXISTS dim.grid_cell_dim(
    grid_cell_sk        UBIGINT                 PRIMARY KEY DEFAULT nextval('dim.grid_cell_dim_grid_cell_sk_seq'),
    grid_level          USMALLINT               NOT NULL,
    grid_cell_id        VARCHAR                 NOT NULL,
    geom                GEOMETRY('EPSG:4326')   NOT NULL    CHECK (ST_GeometryType(geom) = 'POLYGON'),
    area_m2             DOUBLE                  NOT NULL    CHECK (area_m2 > 0),
    centroid            GEOMETRY('EPSG:4326')   NOT NULL    CHECK (ST_GeometryType(centroid) = 'POINT'),
    parent_grid_cell_sk UBIGINT,
    UNIQUE (grid_level, grid_cell_id)
);

COMMENT ON COLUMN dim.grid_cell_dim.grid_cell_sk IS
    'Grid-type-agnostic surrogate key for the cell; FK target for the grid fact';
COMMENT ON COLUMN dim.grid_cell_dim.grid_level IS
    'Cell level/resolution/zoom; 0 for grids without a level hierarchy';
COMMENT ON COLUMN dim.grid_cell_dim.grid_cell_id IS
    'Natural cell key, unique across grid types at the same grid_level, e.g. quadkey:<quadkey>, h3:<index> or square:<x>:<y>';
COMMENT ON COLUMN dim.grid_cell_dim.geom IS
    'Cell boundary in EPSG:4326';
COMMENT ON COLUMN dim.grid_cell_dim.area_m2 IS
    'Geodesic cell area in square meters on the WGS84 spheroid';
COMMENT ON COLUMN dim.grid_cell_dim.centroid IS
    'Cell centroid in EPSG:4326';
COMMENT ON COLUMN dim.grid_cell_dim.parent_grid_cell_sk IS
    'Parent cell at grid_level - 1 for hierarchical grids; null otherwise';
--#endregion

--------------------------------------------------------------------------------------
--#region Facts (attached DuckLake catalog: lakehouse.fact)
--------------------------------------------------------------------------------------
-- Trajectory/stop grid fact
-- Grain: one row per source segment (ais_traj_fact or ais_stop_fact) per touched
-- grid cell per contiguous cell visit, for each loaded grid type. The source
-- segment is identified by exactly one of ais_traj_id and ais_stop_id;
-- traj_type_id is the matching traj_type_dim row ('in motion' for trajectories,
-- 'stationary' for stops).
--
-- The cell is identified by grid_cell_sk, so the fact is independent of the grid
-- system (quadkey, H3, square, ...). Cell level, natural cell id and geometry live
-- in the native dim.grid_cell_dim dimension; grid_type_id is carried on the fact
-- as the grid-system key for fast pruning and grouping.
--
-- The measures are allocated to the part of the segment geometry that intersects
-- the cell. entry_meters, cell_meters and exit_meters partition the cell path at
-- the first and last AIS points inside the cell, and entry_seconds, cell_seconds
-- and exit_seconds partition the time spent in the cell at the same points. The
-- total distance and time spent in the cell are
-- entry_meters + cell_meters + exit_meters and
-- entry_seconds + cell_seconds + exit_seconds.
--
-- entry_point and exit_point are the cell boundary crossing points;
-- entry_fraction and exit_fraction locate them on the source linestring (0 at its
-- start, 1 at its end). entry_exit_meters is the geodesic straight-line distance
-- between them and is null when either point is null. entry_point is null on the
-- first cell and exit_point is null on the last cell, where the source starts or
-- ends inside the cell.
--
-- When the cell has no AIS points, entry_meters, entry_seconds, exit_meters and
-- exit_seconds are zero, and cell_meters/cell_seconds describe the whole cell
-- visit; cell_seconds is then a whole-cell estimate rather than a measured
-- interval. first_ais_point_id and last_ais_point_id identify the AIS points
-- anchoring the cell_* measures and are null when the cell has no AIS points.
--
-- The vessel dimension keys are denormalized from the source segment so grid
-- aggregations can filter and group by vessel attributes without joining the
-- source fact.
CREATE TABLE IF NOT EXISTS lakehouse.fact.ais_traj_grid_fact(
    ais_traj_grid_id     UBIGINT         NOT NULL,
    load_id              UINTEGER        NOT NULL,
    traj_type_id         USMALLINT       NOT NULL,
    ais_traj_id          UINTEGER,
    ais_stop_id          UINTEGER,
    vessel_id            UINTEGER        NOT NULL,
    vessel_config_id     UINTEGER        NOT NULL,
    vessel_type_id       USMALLINT       NOT NULL,
    vessel_name_id       UINTEGER        NOT NULL,
    transponder_type_id  USMALLINT       NOT NULL,
    call_sign_id         UINTEGER        NOT NULL,
    cargo_type_id        USMALLINT       NOT NULL,
    pos_type_id          USMALLINT       NOT NULL,
    grid_type_id         USMALLINT       NOT NULL,
    grid_cell_sk         UBIGINT         NOT NULL,
    entry_date_id        UINTEGER        NOT NULL,
    entry_time_id        UINTEGER        NOT NULL,
    exit_date_id         UINTEGER        NOT NULL,
    exit_time_id         UINTEGER        NOT NULL,
    cell_seq             UINTEGER        NOT NULL,
    cell_visit_no        UINTEGER        NOT NULL,
    is_first_cell        BOOLEAN         NOT NULL,
    is_last_cell         BOOLEAN         NOT NULL,
    entry_meters         NUMERIC(12,1)   NOT NULL,
    cell_meters          NUMERIC(12,1)   NOT NULL,
    exit_meters          NUMERIC(12,1)   NOT NULL,
    entry_point          GEOMETRY('EPSG:4326'),
    entry_fraction       DOUBLE          NOT NULL,
    exit_point           GEOMETRY('EPSG:4326'),
    exit_fraction        DOUBLE          NOT NULL,
    entry_exit_meters    NUMERIC(12,1),
    entry_seconds        NUMERIC(10,1)   NOT NULL,
    cell_seconds         NUMERIC(10,1)   NOT NULL,
    exit_seconds         NUMERIC(10,1)   NOT NULL,
    first_ais_point_id   UBIGINT,
    last_ais_point_id    UBIGINT,
    no_points            UINTEGER,
    calc_speed_avg       NUMERIC(10,1),
    calc_speed_max       NUMERIC(10,1),
    calc_speed_min       NUMERIC(10,1),
    sog_avg              NUMERIC(10,1),
    sog_max              NUMERIC(10,1),
    sog_min              NUMERIC(10,1),
    sog_median           NUMERIC(10,1),
    draught_avg          NUMERIC(10,1),
    draught_min          NUMERIC(10,1),
    draught_max          NUMERIC(10,1),
    ukc_avg              NUMERIC(10,1),
    ukc_min              NUMERIC(10,1),
    ukc_max              NUMERIC(10,1),
    heading_start        NUMERIC(5,1),
    heading_end          NUMERIC(5,1),
    course_delta         NUMERIC(6,1),
    tortuosity           FLOAT
);

ALTER TABLE lakehouse.fact.ais_traj_grid_fact SET SORTED BY (grid_type_id, grid_cell_sk);

COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.ais_traj_grid_id IS
    'Surrogate key for the grid fact row';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.load_id IS
    'FK to dim.load_dim';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.traj_type_id IS
    'FK to dim.traj_type_dim; the in motion row for ais_traj_fact segments and the stationary row for ais_stop_fact segments';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.ais_traj_id IS
    'FK to lakehouse.fact.ais_traj_fact.ais_traj_id; mutually exclusive with ais_stop_id';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.ais_stop_id IS
    'FK to lakehouse.fact.ais_stop_fact.ais_stop_id; mutually exclusive with ais_traj_id';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.vessel_id IS
    'FK to dim.vessel_dim for the source segment vessel';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.vessel_config_id IS
    'FK to dim.vessel_config_dim for the source segment vessel configuration';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.vessel_type_id IS
    'FK to dim.vessel_type_dim for the source segment vessel type';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.vessel_name_id IS
    'FK to dim.vessel_name_dim for the source segment vessel name';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.transponder_type_id IS
    'FK to dim.transponder_type_dim for the source segment transponder type';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.call_sign_id IS
    'FK to dim.call_sign_dim for the source segment vessel call sign';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.cargo_type_id IS
    'FK to dim.cargo_type_dim for the source segment cargo type';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.pos_type_id IS
    'FK to dim.pos_type_dim for the source segment positioning type';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.grid_type_id IS
    'FK to dim.grid_type_dim; carried on the fact as the pruning/grouping key for the grid system';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.grid_cell_sk IS
    'FK to dim.grid_cell_dim; identifies the touched cell in the grid-type-agnostic cell dimension';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.entry_date_id IS
    'FK to dim.date_dim for the cell entry timestamp';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.entry_time_id IS
    'FK to dim.time_dim for the cell entry timestamp';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.exit_date_id IS
    'FK to dim.date_dim for the cell exit timestamp';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.exit_time_id IS
    'FK to dim.time_dim for the cell exit timestamp';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.cell_seq IS
    '1-based order of the cell visit along the source segment';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.cell_visit_no IS
    '1-based contiguous visit number for this cell within the source segment (re-entry increments it)';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.is_first_cell IS
    'True when this is the first touched cell of the source segment';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.is_last_cell IS
    'True when this is the last touched cell of the source segment';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.entry_meters IS
    'Spheroid length in meters from the cell entry point to the first AIS point inside the cell; 0 when the cell has no AIS points';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.cell_meters IS
    'Spheroid length in meters between the first and last AIS points inside the cell; the whole cell length when the cell has no AIS points';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.exit_meters IS
    'Spheroid length in meters from the last AIS point inside the cell to the cell exit point; 0 when the cell has no AIS points';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.entry_point IS
    'Cell entry point as a POINT in EPSG:4326; may be null when is_first_cell is true (the source starts inside the cell)';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.entry_fraction IS
    'Interpolation fraction (0..1) along the source traj/stop linestring at the cell entry point; 0 when the source starts inside the cell';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.exit_point IS
    'Cell exit point as a POINT in EPSG:4326; may be null when is_last_cell is true (the source ends inside the cell)';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.exit_fraction IS
    'Interpolation fraction (0..1) along the source traj/stop linestring at the cell exit point; 1 when the source ends inside the cell';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.entry_exit_meters IS
    'Geodesic straight-line distance in meters between entry_point and exit_point; null when either point is null';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.entry_seconds IS
    'Estimated time in seconds from the cell entry point to the first AIS point inside the cell; 0 when the cell has no AIS points';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.cell_seconds IS
    'Known accumulated time in seconds between consecutive AIS points inside the cell; the whole-cell estimate when the cell has no AIS points. Total estimated cell time is entry_seconds + cell_seconds + exit_seconds';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.exit_seconds IS
    'Estimated time in seconds from the last AIS point inside the cell to the cell exit point; 0 when the cell has no AIS points';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.first_ais_point_id IS
    'FK to lakehouse.fact.ais_point_fact.ais_point_id for the first AIS point inside the cell; null when the cell has no AIS points';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.last_ais_point_id IS
    'FK to lakehouse.fact.ais_point_fact.ais_point_id for the last AIS point inside the cell; null when the cell has no AIS points';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.no_points IS
    'Number of AIS points inside the cell when point-level attribution is available; null otherwise. cell_seconds is a whole-cell estimate when no_points is null or 0';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.calc_speed_avg IS
    'Average speed over ground in knots for the cell visit: (entry_meters + cell_meters + exit_meters) / (entry_seconds + cell_seconds + exit_seconds); null when total seconds is 0';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.calc_speed_max IS
    'Maximum point-to-point calculated speed in knots inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.calc_speed_min IS
    'Minimum point-to-point calculated speed in knots inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.sog_avg IS
    'Average reported SOG in knots inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.sog_max IS
    'Maximum reported SOG in knots inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.sog_min IS
    'Minimum reported SOG in knots inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.sog_median IS
    'Median reported SOG in knots inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.draught_avg IS
    'Average reported draught in meters inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.draught_min IS
    'Minimum reported draught in meters inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.draught_max IS
    'Maximum reported draught in meters inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.ukc_avg IS
    'Average under-keel clearance in meters inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.ukc_min IS
    'Minimum under-keel clearance in meters inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.ukc_max IS
    'Maximum under-keel clearance in meters inside the cell; null without point-level data';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.heading_start IS
    'Bearing in degrees at the cell entry point';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.heading_end IS
    'Bearing in degrees at the cell exit point';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.course_delta IS
    'Signed heading change in degrees between cell entry and exit (-180..180)';
COMMENT ON COLUMN lakehouse.fact.ais_traj_grid_fact.tortuosity IS
    'Total length inside the cell (entry_meters + cell_meters + exit_meters) divided by entry_exit_meters; 1 for a straight pass';
--#endregion
--------------------------------------------------------------------------------------
