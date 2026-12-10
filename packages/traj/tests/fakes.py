"""
An in-memory DuckDB database that stands in for the Hardcharger ADBC
connection in the tests, with the tables the gap update reads and writes.
"""

import duckdb
import pyarrow as pa
from aau_ais_core.duckdb_macros import create_temporal_id_to_timestamp
from aau_ais_schema import IngestionContext


class FakeCursor:
    def __init__(self, con: duckdb.DuckDBPyConnection):
        self.__con = con

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, q: str, parameters=None):
        self.__con.execute(q, parameters)
        return self.__con

    def fetchall(self):
        return self.__con.fetchall()

    def adbc_ingest(self, table, data, mode, temporary):
        assert mode == "replace" and temporary
        self.__con.register("ingest_data", data)
        self.__con.execute(
            f'CREATE OR REPLACE TEMP TABLE "{table}" AS SELECT * FROM ingest_data'
        )
        self.__con.unregister("ingest_data")


class FakeConnection:
    """
    The part of an ADBC connection that the gap update uses. Every statement
    commits at once, as an ADBC ingest does on Hardcharger, so commit and
    rollback do nothing.
    """

    def __init__(self):
        self.duckdb = duckdb.connect()
        self.duckdb.load_extension("spatial")
        self.duckdb.execute("ATTACH ':memory:' AS lakehouse")
        self.duckdb.execute("CREATE SCHEMA lakehouse.fact")
        self.duckdb.execute("CREATE SCHEMA dim")
        create_temporal_id_to_timestamp(self.duckdb)
        self.duckdb.execute(
            "CREATE MACRO stot(date_id, time_id) AS temporal_id_to_timestamp(date_id, time_id)"
        )
        self.duckdb.execute(LOAD_DIM)
        self.duckdb.execute(GAP_FACT)

    def cursor(self):
        return FakeCursor(self.duckdb)

    def commit(self):
        pass

    def rollback(self):
        pass


LOAD_DIM = """
CREATE SEQUENCE dim.load_dim_load_id_seq START WITH 1;
CREATE TABLE dim.load_dim(
    load_id         UINTEGER        PRIMARY KEY DEFAULT nextval('dim.load_dim_load_id_seq'),
    src_id          VARCHAR(100)    NOT NULL,
    dst_tbl         VARCHAR(100)    NOT NULL,
    start_ts        TIMESTAMP       NOT NULL,
    end_ts          TIMESTAMP,
    total_duration  INTERVAL,
    no_rows         UBIGINT,
    ingest_start_ts TIMESTAMP,
    ingest_end_ts   TIMESTAMP,
    ingest_duration INTERVAL,
    ingest_per_sec  FLOAT,
    failed          BOOLEAN,
    deleted         BOOLEAN
);
"""

GAP_FACT = """
CREATE TABLE lakehouse.fact.ais_gap_fact(
    load_id                 UINTEGER    NOT NULL,
    vessel_id               UINTEGER    NOT NULL,
    start_traj_id           UINTEGER,
    start_stop_id           UINTEGER,
    end_traj_id             UINTEGER,
    end_stop_id             UINTEGER,
    start_date_id           UINTEGER,
    start_time_id           UINTEGER,
    end_date_id             UINTEGER,
    end_time_id             UINTEGER,
    gap_type                VARCHAR,
    seconds                 INT
);
"""


def fake_load(ctx: IngestionContext, gaps: pa.Table) -> None:
    """Stands in for load_gap_fact.load: appends the gaps with the load id."""
    ctx.ingest_started()
    con = ctx.connection.duckdb  # type: ignore[attr-defined]
    con.register("new_gaps", gaps)
    con.execute(
        """
INSERT INTO lakehouse.fact.ais_gap_fact BY NAME
SELECT
    $1 AS load_id,
    vessel_id,
    start_traj_id, start_stop_id, end_traj_id, end_stop_id,
    start_date_id, start_time_id, end_date_id, end_time_id,
    gap_type,
    seconds
FROM new_gaps;
""",
        [ctx.id],
    )
    con.unregister("new_gaps")
    ctx.ingest_stopped()


class FakeLakehouse(FakeConnection):
    """
    A FakeConnection with the dimensions of a set of sampled tracks (in the
    shape of extract_traj_to_gap.extract, points as WKB), whose trajectory and
    stop facts are loaded a day at a time.
    """

    def __init__(self, tracks: pa.Table):
        super().__init__()
        con = self.duckdb
        con.register("sample", tracks)
        con.execute(
            """
CREATE TABLE dim.vessel_dim AS
SELECT DISTINCT vessel_id, mmsi, imo FROM sample;

CREATE TABLE dim.transponder_type_dim AS
SELECT row_number() OVER (ORDER BY transponder_type) AS transponder_type_id, transponder_type
FROM (SELECT DISTINCT transponder_type FROM sample);

CREATE TABLE dim.vessel_type_dim AS
SELECT row_number() OVER (ORDER BY vessel_type) AS vessel_type_id, vessel_type
FROM (SELECT DISTINCT vessel_type FROM sample);

CREATE TABLE dim.traj_state_change_dim AS
SELECT row_number() OVER (ORDER BY state_change) AS state_change_id, state_change
FROM (SELECT DISTINCT state_change FROM sample);

CREATE TABLE dim.traj_geom_dim AS
SELECT ais_traj_id AS geom_id, ST_GeomFromWKB(start_point) AS start_point, ST_GeomFromWKB(end_point) AS end_point
FROM sample WHERE ais_traj_id IS NOT NULL;

CREATE TABLE dim.stop_geom_dim AS
SELECT ais_stop_id AS geom_id, ST_GeomFromWKB(start_point) AS start_point, ST_GeomFromWKB(end_point) AS end_point
FROM sample WHERE ais_stop_id IS NOT NULL;

CREATE TABLE sample_facts AS
SELECT
    s.ais_traj_id, s.ais_stop_id, s.vessel_id,
    t.transponder_type_id, v.vessel_type_id, c.state_change_id, s.alpha2,
    s.start_date_id, s.end_date_id, s.start_time_id, s.end_time_id,
    coalesce(s.ais_traj_id, s.ais_stop_id) AS geom_id
FROM sample AS s
    INNER JOIN dim.transponder_type_dim AS t USING (transponder_type)
    INNER JOIN dim.vessel_type_dim AS v USING (vessel_type)
    INNER JOIN dim.traj_state_change_dim AS c USING (state_change);

CREATE TABLE lakehouse.fact.ais_traj_fact AS
SELECT 0::UINTEGER AS load_id, * EXCLUDE (ais_stop_id) FROM sample_facts WHERE false;

CREATE TABLE lakehouse.fact.ais_stop_fact AS
SELECT 0::UINTEGER AS load_id, * EXCLUDE (ais_traj_id) FROM sample_facts WHERE false;
"""
        )
        con.unregister("sample")

    def __register(self, src_id: str, dst_tbl: str) -> int:
        return self.duckdb.execute(
            "INSERT INTO dim.load_dim (src_id, dst_tbl, start_ts, failed, deleted) "
            "VALUES (?, ?, now(), false, false) RETURNING load_id",
            [src_id, dst_tbl],
        ).fetchall()[0][0]

    def load_tracks(self, date_id: int, without: tuple[int, ...] = ()) -> None:
        """
        Loads the trajectories and stops of date_id, as the trajectory load
        does, replacing those already loaded. without: vessels to leave out.
        """
        src_id = f"ais-traj-{date_id}.pq"
        for table, key, other in [
            ("ais_traj_fact", "ais_traj_id", "ais_stop_id"),
            ("ais_stop_fact", "ais_stop_id", "ais_traj_id"),
        ]:
            dst_tbl = f"lakehouse.fact.{table}"
            self.duckdb.execute(
                f"DELETE FROM {dst_tbl} WHERE start_date_id = ?", [date_id]
            )
            load_id = self.__register(src_id, dst_tbl)
            self.duckdb.execute(
                f"INSERT INTO {dst_tbl} "
                f"SELECT ?::UINTEGER, * EXCLUDE ({other}) FROM sample_facts "
                f"WHERE start_date_id = ? AND {key} IS NOT NULL "
                f"AND NOT list_contains(?::UINTEGER[], vessel_id)",
                [load_id, date_id, list(without)],
            )

    def gaps(self) -> list[dict]:
        return (
            self.duckdb.execute("SELECT * FROM lakehouse.fact.ais_gap_fact")
            .to_arrow_table()
            .to_pylist()
        )
