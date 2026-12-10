import pyarrow as pa
import pytest

from aau_ais_traj import transform_traj_to_gap

duckdb = pytest.importorskip("duckdb")


def _tracks(rows: list[tuple[int, int, int, int, int, str]]) -> pa.Table:
    con = duckdb.connect()
    con.load_extension("spatial")
    con.execute(
        """
create table tracks (
    mmsi uinteger, imo uinteger, transponder_type varchar, vessel_type varchar,
    alpha2 varchar, start_date_id uinteger, end_date_id uinteger,
    start_time_id uinteger, end_time_id uinteger, type varchar,
    state_change varchar, start_point geometry, end_point geometry
);
"""
    )
    for mmsi, start_date_id, start_time_id, end_date_id, end_time_id, type in rows:
        con.execute(
            "insert into tracks values (?, null, 'class a', 'cargo', 'DK', ?, ?, ?, ?, ?, "
            "'initial', ST_Point(10, 56), ST_Point(10.1, 56.1));",
            [mmsi, start_date_id, end_date_id, start_time_id, end_time_id, type],
        )
    return con.query("select * from tracks").to_arrow_table()


def _spans(gaps: pa.Table) -> list[tuple]:
    return sorted(
        zip(
            gaps["start_time_id"].to_pylist(),
            gaps["end_time_id"].to_pylist(),
            gaps["gap_type"].to_pylist(),
        )
    )


def test_gaps_between_consecutive_tracks():
    gaps = transform_traj_to_gap.transform(
        _tracks(
            [
                (1, 20260101, 10000, 20260101, 20000, "in motion"),
                (1, 20260101, 30000, 20260101, 40000, "stationary"),
                (1, 20260101, 50000, 20260101, 60000, "in motion"),
            ]
        )
    )

    assert _spans(gaps) == [(20000, 30000, "ts"), (40000, 50000, "st")]


def test_overlapping_tracks_do_not_create_gaps():
    gaps = transform_traj_to_gap.transform(
        _tracks(
            [
                (1, 20260101, 10000, 20260101, 40000, "in motion"),
                (1, 20260101, 30000, 20260101, 50000, "stationary"),
                (1, 20260101, 60000, 20260101, 70000, "in motion"),
            ]
        )
    )

    assert _spans(gaps) == [(50000, 60000, "st")]
