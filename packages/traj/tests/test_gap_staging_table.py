"""
Tests of the cross-day gap staging table against an in-memory DuckDB database
that stands in for Hardcharger.
"""

from datetime import date

import duckdb
import pyarrow as pa
import pytest
from aau_ais_core.duckdb_macros import create_temporal_id_to_timestamp

from aau_ais_traj.gap_staging_table import StagingTable

COLUMNS = [
    "mmsi",
    "imo",
    "transponder_type",
    "vessel_type",
    "alpha2",
    "start_date_id",
    "end_date_id",
    "start_time_id",
    "end_time_id",
    "type",
    "state_change",
    "start_point",
    "end_point",
]


class _Cursor:
    def __init__(self, con: duckdb.DuckDBPyConnection):
        self.__con = con

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, q: str, parameters=None):
        self.__con.execute(q, parameters)
        return self.__con

    def adbc_ingest(self, table, data, mode, temporary):
        assert mode == "replace" and temporary
        self.__con.register("ingest_data", data)
        self.__con.execute(
            f'CREATE OR REPLACE TEMP TABLE "{table}" AS SELECT * FROM ingest_data'
        )
        self.__con.unregister("ingest_data")


class _Connection:
    """The part of an ADBC connection that StagingTable uses."""

    def __init__(self):
        self.duckdb = duckdb.connect()
        self.duckdb.execute("ATTACH ':memory:' AS lakehouse")
        self.duckdb.execute("CREATE SCHEMA lakehouse.staging")
        create_temporal_id_to_timestamp(self.duckdb)
        self.duckdb.execute(
            "CREATE MACRO stot(date_id, time_id) AS temporal_id_to_timestamp(date_id, time_id)"
        )

    def cursor(self):
        return _Cursor(self.duckdb)


def _track(mmsi, start_date_id, start_time_id, end_date_id, end_time_id):
    return {
        "mmsi": mmsi,
        "imo": None,
        "transponder_type": "class a",
        "vessel_type": "cargo",
        "alpha2": "DK",
        "start_date_id": start_date_id,
        "end_date_id": end_date_id,
        "start_time_id": start_time_id,
        "end_time_id": end_time_id,
        "type": "in motion",
        "state_change": "initial",
        "start_point": f"start {start_date_id} {start_time_id}",
        "end_point": f"end {end_date_id} {end_time_id}",
    }


def _table(tracks: list[dict]) -> pa.Table:
    schema = pa.schema(
        [
            (c, pa.uint32())
            if c in COLUMNS[:2] or c.endswith("_id")
            else (c, pa.string())
            for c in COLUMNS
        ]
    )
    return pa.Table.from_pylist(tracks, schema=schema)


def _staging_rows(con: _Connection) -> set[tuple]:
    rows = con.duckdb.execute(
        "SELECT mmsi, start_date_id, start_time_id, end_date_id, end_time_id "
        "FROM lakehouse.staging.cross_day_gap"
    ).fetchall()
    return set(rows)


@pytest.fixture
def con() -> _Connection:
    con = _Connection()
    # The staging table after loading the days 20260102 and 20260103
    tracks = _table(
        [
            _track(1, 20260102, 10000, 20260102, 20000),  # first of vessel 1
            _track(1, 20260102, 230000, 20260102, 235959),
            _track(1, 20260103, 10000, 20260103, 120000),  # last of vessel 1
            _track(2, 20260103, 80000, 20260103, 90000),  # only track of vessel 2
        ]
    )
    con.duckdb.register("tracks", tracks)
    con.duckdb.execute(
        "CREATE TABLE lakehouse.staging.cross_day_gap AS SELECT * FROM tracks"
    )
    con.duckdb.execute(
        "ALTER TABLE lakehouse.staging.cross_day_gap ALTER mmsi SET NOT NULL"
    )
    return con


def test_range_is_by_start_date(con: _Connection):
    staging = StagingTable(con)  # type: ignore[arg-type]
    assert staging.min_date == date(2026, 1, 2)
    assert staging.max_date == date(2026, 1, 3)


def test_merge_into_next_day_uses_last_track_of_each_vessel(con: _Connection):
    data = _table([_track(1, 20260104, 30000, 20260104, 40000)])

    merged = StagingTable(con).merge_into(data)  # type: ignore[arg-type]

    rows = {
        (r["mmsi"], r["start_date_id"], r["start_time_id"]) for r in merged.to_pylist()
    }
    # The last track of vessel 1 is on 20260103, not the last track of 20260102
    assert rows == {
        (1, 20260103, 10000),
        (2, 20260103, 80000),
        (1, 20260104, 30000),
    }


def test_merge_into_previous_day_uses_first_track_of_each_vessel(con: _Connection):
    data = _table([_track(1, 20260101, 30000, 20260101, 40000)])

    merged = StagingTable(con).merge_into(data)  # type: ignore[arg-type]

    rows = {
        (r["mmsi"], r["start_date_id"], r["start_time_id"]) for r in merged.to_pylist()
    }
    assert rows == {
        (1, 20260102, 10000),
        (2, 20260103, 80000),
        (1, 20260101, 30000),
    }


def test_expand_with_next_day_keeps_first_and_last_track(con: _Connection):
    data = _table([_track(1, 20260104, 30000, 20260104, 40000)])

    StagingTable(con).expand(data)  # type: ignore[arg-type]

    assert _staging_rows(con) == {
        (1, 20260102, 10000, 20260102, 20000),
        (1, 20260104, 30000, 20260104, 40000),
        (2, 20260103, 80000, 20260103, 90000),
    }


def test_expand_with_previous_day_keeps_first_and_last_track(con: _Connection):
    data = _table([_track(2, 20260101, 30000, 20260101, 40000)])

    StagingTable(con).expand(data)  # type: ignore[arg-type]

    assert _staging_rows(con) == {
        (1, 20260102, 10000, 20260102, 20000),
        (1, 20260103, 10000, 20260103, 120000),
        (2, 20260101, 30000, 20260101, 40000),
        (2, 20260103, 80000, 20260103, 90000),
    }


@pytest.mark.parametrize("date_id", [20260101, 20260104])
def test_validate_date_id_accepts_neighbouring_days(con: _Connection, date_id: int):
    StagingTable(con).validate_date_id(date_id)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("date_id", "message"),
    [
        (20251231, "not consecutive"),
        (20260105, "not consecutive"),
        (20260102, "already loaded"),
        (20260103, "already loaded"),
    ],
)
def test_validate_date_id_rejects_other_days(
    con: _Connection, date_id: int, message: str
):
    with pytest.raises(ValueError, match=message):
        StagingTable(con).validate_date_id(date_id)  # type: ignore[arg-type]


def test_merge_into_rejects_a_day_that_is_not_consecutive(con: _Connection):
    data = _table([_track(1, 20260105, 30000, 20260105, 40000)])

    with pytest.raises(ValueError, match="No consecutive dates"):
        StagingTable(con).merge_into(data)  # type: ignore[arg-type]


def test_a_track_across_midnight_does_not_move_the_range(con: _Connection):
    # The last track of 20260104 ends on 20260105, so day 20260105 is next
    StagingTable(con).expand(  # type: ignore[arg-type]
        _table([_track(1, 20260104, 230000, 20260105, 10000)])
    )

    staging = StagingTable(con)  # type: ignore[arg-type]
    assert staging.max_date == date(2026, 1, 4)
    staging.validate_date_id(20260105)


def test_expand_keeps_the_table_definition(con: _Connection):
    StagingTable(con).expand(  # type: ignore[arg-type]
        _table([_track(1, 20260104, 30000, 20260104, 40000)])
    )

    nullable = con.duckdb.execute(
        "SELECT is_nullable FROM information_schema.columns "
        "WHERE table_catalog = 'lakehouse' AND table_name = 'cross_day_gap' "
        "AND column_name = 'mmsi'"
    ).fetchall()
    assert nullable == [("NO",)]
