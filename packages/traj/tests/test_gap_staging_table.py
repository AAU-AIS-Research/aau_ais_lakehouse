"""
Tests of the cross-day gap staging table against an in-memory DuckDB database
that stands in for Hardcharger.
"""

from datetime import date
from itertools import count

import pyarrow as pa
import pytest

from aau_ais_traj.gap_staging_table import StagingTable
from tests.fakes import FakeConnection as _Connection

COLUMNS = [
    "vessel_id",
    "ais_traj_id",
    "ais_stop_id",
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


_TRACK_IDS = count(1)


def _track(vessel_id, start_date_id, start_time_id, end_date_id, end_time_id):
    return {
        "vessel_id": vessel_id,
        "ais_traj_id": next(_TRACK_IDS),
        "ais_stop_id": None,
        "mmsi": 219000000,
        "imo": None if vessel_id == 1 else vessel_id,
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
            if c in ("mmsi", "imo") or c.endswith("_id")
            else (c, pa.string())
            for c in COLUMNS
        ]
    )
    return pa.Table.from_pylist(tracks, schema=schema)


def _staging_rows(con: _Connection) -> set[tuple]:
    rows = con.duckdb.execute(
        "SELECT vessel_id, start_date_id, start_time_id, end_date_id, end_time_id "
        "FROM lakehouse.staging.cross_day_gap"
    ).fetchall()
    return set(rows)


@pytest.fixture
def con() -> _Connection:
    con = _Connection()
    # The staging table after loading the days 20260102 and 20260103. The two
    # vessels share an mmsi.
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
        (r["vessel_id"], r["start_date_id"], r["start_time_id"])
        for r in merged.to_pylist()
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
        (r["vessel_id"], r["start_date_id"], r["start_time_id"])
        for r in merged.to_pylist()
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


def test_merge_into_rejects_tracks_staged_without_keys(con: _Connection):
    con.duckdb.execute(
        "UPDATE lakehouse.staging.cross_day_gap SET ais_traj_id = NULL "
        "WHERE vessel_id = 2"
    )
    data = _table([_track(1, 20260104, 30000, 20260104, 40000)])

    with pytest.raises(ValueError, match="rebuild the staging table"):
        StagingTable(con).merge_into(data)  # type: ignore[arg-type]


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
