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
    vessel_id uinteger, ais_traj_id uinteger, ais_stop_id uinteger, mmsi uinteger, imo uinteger, transponder_type varchar, vessel_type varchar,
    alpha2 varchar, start_date_id uinteger, end_date_id uinteger,
    start_time_id uinteger, end_time_id uinteger, type varchar,
    state_change varchar, start_point geometry, end_point geometry
);
"""
    )
    for track_id, row in enumerate(rows, start=1):
        vessel_id, start_date_id, start_time_id, end_date_id, end_time_id, type = row
        traj_id = track_id if type == "in motion" else None
        stop_id = None if type == "in motion" else track_id
        con.execute(
            "insert into tracks values (?, ?, ?, 219000000, null, 'class a', 'cargo', 'DK', "
            "?, ?, ?, ?, ?, 'initial', ST_Point(10, 56), ST_Point(10.1, 56.1));",
            [
                vessel_id,
                traj_id,
                stop_id,
                start_date_id,
                end_date_id,
                start_time_id,
                end_time_id,
                type,
            ],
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


def test_gaps_reference_their_tracks_by_key():
    gaps = transform_traj_to_gap.transform(
        _tracks(
            [
                (1, 20260101, 10000, 20260101, 20000, "in motion"),
                (1, 20260101, 30000, 20260101, 40000, "stationary"),
                (1, 20260101, 50000, 20260101, 60000, "in motion"),
            ]
        )
    )

    keys = gaps.select(
        ["vessel_id", "start_traj_id", "start_stop_id", "end_traj_id", "end_stop_id"]
    ).to_pylist()
    assert sorted(keys, key=lambda k: k["start_traj_id"] or k["start_stop_id"]) == [
        {
            "vessel_id": 1,
            "start_traj_id": 1,
            "start_stop_id": None,
            "end_traj_id": None,
            "end_stop_id": 2,
        },
        {
            "vessel_id": 1,
            "start_traj_id": None,
            "start_stop_id": 2,
            "end_traj_id": 3,
            "end_stop_id": None,
        },
    ]


def test_vessels_that_share_an_mmsi_get_separate_gaps():
    gaps = transform_traj_to_gap.transform(
        _tracks(
            [
                (1, 20260101, 10000, 20260101, 20000, "in motion"),
                (2, 20260101, 30000, 20260101, 40000, "in motion"),
                (1, 20260101, 50000, 20260101, 60000, "in motion"),
                (2, 20260101, 70000, 20260101, 80000, "in motion"),
            ]
        )
    )

    actual = sorted(
        zip(
            gaps["vessel_id"].to_pylist(),
            gaps["start_time_id"].to_pylist(),
            gaps["end_time_id"].to_pylist(),
        )
    )
    assert actual == [(1, 20000, 50000), (2, 40000, 70000)]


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


def test_gaps_follow_time_order_across_hour_midnight_and_day_boundaries():
    rows = [
        (1, 20260101, 93000, 20260101, 95959, "in motion"),
        (1, 20260101, 100000, 20260101, 120000, "stationary"),
        (1, 20260101, 235000, 20260101, 235959, "in motion"),
        (1, 20260102, 0, 20260102, 500, "in motion"),
        (1, 20260102, 600, 20260102, 10000, "stationary"),
        (1, 20260110, 80000, 20260110, 90000, "in motion"),
    ]

    gaps = transform_traj_to_gap.transform(_tracks(list(reversed(rows))))

    actual = sorted(
        zip(
            gaps["start_date_id"].to_pylist(),
            gaps["start_time_id"].to_pylist(),
            gaps["end_date_id"].to_pylist(),
            gaps["end_time_id"].to_pylist(),
            gaps["gap_type"].to_pylist(),
            gaps["seconds"].to_pylist(),
        )
    )
    assert actual == [
        (20260101, 95959, 20260101, 100000, "ts", 1),
        (20260101, 120000, 20260101, 235000, "st", 42600),
        (20260101, 235959, 20260102, 0, "tt", 1),
        (20260102, 500, 20260102, 600, "ts", 60),
        (20260102, 10000, 20260110, 80000, "st", 8 * 86400 + 7 * 3600),
    ]
