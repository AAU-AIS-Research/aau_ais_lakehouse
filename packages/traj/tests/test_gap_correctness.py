"""
Correctness of the gaps between tracks (trajectories and stops), on tracks
sampled from the lakehouse.

tests/data/gaps holds four consecutive days (20260310 to 20260313) of tracks
for 27 vessels, in the shape of extract_traj_to_gap, and the gaps between
them in lakehouse.fact.ais_gap_fact. The vessels cover: many tracks a day,
no tracks on the middle days, a single track, a null imo, one mmsi with
both a null and a set imo, the first or the last day only, and tracks that
start just after midnight.

The gaps are checked against:
- an independent construction in Python from the tracks,
- the gaps in the lakehouse, including the keys of the tracks they join,
- the gaps of loading the days one at a time, in any consecutive order,
  through the staging table,
- the gaps of the tracks in another row order.
"""

import hashlib
import random
import struct
from collections import defaultdict
from datetime import datetime
from itertools import pairwise
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from aau_ais_traj import transform_traj_to_gap
from aau_ais_traj.gap_staging_table import StagingTable
from tests.fakes import FakeConnection

DATA = Path(__file__).parent / "data" / "gaps"
DAYS = [20260310, 20260311, 20260312, 20260313]
GAP_TYPES = {
    ("in motion", "in motion"): "tt",
    ("in motion", "stationary"): "ts",
    ("stationary", "in motion"): "st",
    ("stationary", "stationary"): "ss",
}
KEY = ["vessel_id", "start_date_id", "start_time_id", "end_date_id", "end_time_id"]

Key = tuple[int, int, int, int, int]


def _spatial_con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.load_extension("spatial")
    return con


def _timestamp(date_id: int, time_id: int) -> datetime:
    return datetime.strptime(f"{date_id:08d}{time_id:06d}", "%Y%m%d%H%M%S")


def _point(wkb: bytes) -> tuple[float, float]:
    byte_order, geom_type, x, y = struct.unpack("<BIdd", wkb)
    assert (byte_order, geom_type) == (1, 1), "expected a little-endian 2D point"
    return x, y


@pytest.fixture(scope="module")
def raw_tracks() -> list[dict]:
    return (
        duckdb.read_parquet((DATA / "tracks.parquet").as_posix())
        .to_arrow_table()
        .to_pylist()
    )


@pytest.fixture(scope="module")
def tracks() -> pa.Table:
    """The sampled tracks, with geometries, as extract_traj_to_gap returns them."""
    with _spatial_con() as con:
        return con.query(
            f"""
select * replace (
    ST_GeomFromWKB(start_point) as start_point,
    ST_GeomFromWKB(end_point)   as end_point
)
from read_parquet('{DATA / "tracks.parquet"}');
"""
        ).to_arrow_table()


@pytest.fixture(scope="module")
def all_at_once(tracks: pa.Table) -> pa.Table:
    return transform_traj_to_gap.transform(tracks)


def _gap_rows(gaps: pa.Table) -> dict[Key, dict]:
    """The gaps by key, with their geometry as start and end coordinates."""
    with _spatial_con() as con:
        con.register("gaps", gaps)
        rows = (
            con.query(
                """
select
    vessel_id, start_date_id, start_time_id, end_date_id, end_time_id,
    start_traj_id, start_stop_id, end_traj_id, end_stop_id,
    gap_type,
    state_change,
    seconds::bigint                         as seconds,
    meters,
    required_avg_speed_kt,
    [ST_X(ST_StartPoint(geom)), ST_Y(ST_StartPoint(geom))] as start_xy,
    [ST_X(ST_EndPoint(geom)), ST_Y(ST_EndPoint(geom))]     as end_xy
from gaps;
"""
            )
            .to_arrow_table()
            .to_pylist()
        )
    by_key = {tuple(r[k] for k in KEY): r for r in rows}
    assert len(by_key) == len(rows), "two gaps share a key"
    return by_key


def _expected_gaps(raw_tracks: list[dict]) -> dict[Key, dict]:
    """The gaps between consecutive tracks per vessel, built in Python."""
    vessels = defaultdict(list)
    for track in raw_tracks:
        vessels[track["vessel_id"]].append(track)

    expected = {}
    for vessel_id, vessel_tracks in vessels.items():
        vessel_tracks.sort(
            key=lambda t: (
                _timestamp(t["start_date_id"], t["start_time_id"]),
                _timestamp(t["end_date_id"], t["end_time_id"]),
            )
        )
        for prev, next in pairwise(vessel_tracks):
            start = _timestamp(prev["end_date_id"], prev["end_time_id"])
            end = _timestamp(next["start_date_id"], next["start_time_id"])
            key = (
                vessel_id,
                prev["end_date_id"],
                prev["end_time_id"],
                next["start_date_id"],
                next["start_time_id"],
            )
            expected[key] = {
                "start_traj_id": prev["ais_traj_id"],
                "start_stop_id": prev["ais_stop_id"],
                "end_traj_id": next["ais_traj_id"],
                "end_stop_id": next["ais_stop_id"],
                "gap_type": GAP_TYPES[(prev["type"], next["type"])],
                "seconds": int((end - start).total_seconds()),
                "start_xy": list(_point(prev["end_point"])),
                "end_xy": list(_point(next["start_point"])),
            }
    return expected


def _load_day_by_day(
    tracks: pa.Table, order: list[int]
) -> tuple[pa.Table, FakeConnection]:
    """Creates the gaps one day at a time, as the gap load does."""
    con = FakeConnection()
    con.duckdb.register("no_tracks", tracks.slice(0, 0))
    con.duckdb.execute(
        "CREATE TABLE lakehouse.staging.cross_day_gap AS SELECT * FROM no_tracks"
    )

    gaps = []
    for date_id in order:
        data = tracks.filter(pc.equal(tracks["start_date_id"], pa.scalar(date_id)))
        StagingTable(con).validate_date_id(date_id)  # type: ignore[arg-type]
        merged = StagingTable(con).merge_into(data)  # type: ignore[arg-type]
        gaps.append(transform_traj_to_gap.transform(merged))
        StagingTable(con).expand(data)  # type: ignore[arg-type]
    return pa.concat_tables(gaps, promote_options="permissive"), con


def test_sample_data_matches_its_checksums():
    for line in (DATA / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split()
        actual = hashlib.sha256((DATA / name).read_bytes()).hexdigest()
        assert actual == digest, f"{name} differs from the sampled file"


def test_sample_covers_the_cases(raw_tracks: list[dict]):
    vessels = {(t["vessel_id"], t["mmsi"], t["imo"]) for t in raw_tracks}
    assert len({v for v, _, _ in vessels}) == len(vessels), (
        "a vessel_id is one (mmsi, imo)"
    )
    mmsis = defaultdict(set)
    for _, mmsi, imo in vessels:
        mmsis[mmsi].add(imo)

    assert {t["start_date_id"] for t in raw_tracks} == set(DAYS)
    assert {t["type"] for t in raw_tracks} == {"in motion", "stationary"}
    assert any(imo is None for _, _, imo in vessels)
    assert any(None in imos and len(imos) > 1 for imos in mmsis.values())
    assert any(t["start_time_id"] < 100 for t in raw_tracks)


def test_one_gap_between_each_pair_of_consecutive_tracks(
    raw_tracks: list[dict], all_at_once: pa.Table
):
    expected = _expected_gaps(raw_tracks)
    actual = _gap_rows(all_at_once)

    assert actual.keys() == expected.keys()
    for key, gap in expected.items():
        for column, value in gap.items():
            assert actual[key][column] == pytest.approx(value), (key, column)


def test_gaps_and_tracks_form_one_chain_per_vessel(
    raw_tracks: list[dict], all_at_once: pa.Table
):
    """Per vessel: track, gap, track, ..., track, each starting where the last ends."""
    items = defaultdict(list)
    for t in raw_tracks:
        items[t["vessel_id"]].append(
            (
                _timestamp(t["start_date_id"], t["start_time_id"]),
                _timestamp(t["end_date_id"], t["end_time_id"]),
                "track",
            )
        )
    for g in all_at_once.to_pylist():
        items[g["vessel_id"]].append((g["start_ts"], g["end_ts"], "gap"))

    for vessel, chain in items.items():
        chain.sort()
        kinds = [kind for _, _, kind in chain]
        assert kinds == ["track", "gap"] * (len(chain) // 2) + ["track"], vessel
        for start, end, _ in chain:
            assert start <= end, vessel
        for (_, end, _), (next_start, _, _) in pairwise(chain):
            assert end == next_start, vessel
        for start, end, kind in chain:
            if kind == "gap":
                assert start < end, f"{vessel}: a gap must end after it starts"


def test_gaps_match_the_lakehouse(all_at_once: pa.Table):
    with _spatial_con() as con:
        production = con.query(
            f"""
select * replace (ST_GeomFromWKB(geom) as geom)
from read_parquet('{DATA / "gaps.parquet"}');
"""
        ).to_arrow_table()

    expected = _gap_rows(production)
    actual = _gap_rows(all_at_once)

    assert actual.keys() == expected.keys()
    for key, gap in expected.items():
        for column, value in gap.items():
            assert actual[key][column] == pytest.approx(value), (key, column)


@pytest.mark.parametrize(
    "order",
    [
        [20260310, 20260311, 20260312, 20260313],
        [20260313, 20260312, 20260311, 20260310],
        [20260311, 20260310, 20260312, 20260313],
        [20260312, 20260313, 20260311, 20260310],
        [20260311, 20260312, 20260310, 20260313],
    ],
    ids=lambda order: "-".join(str(d)[-2:] for d in order),
)
def test_loading_one_day_at_a_time_gives_the_same_gaps(
    tracks: pa.Table, raw_tracks: list[dict], all_at_once: pa.Table, order: list[int]
):
    gaps, con = _load_day_by_day(tracks, order)

    assert len(gaps) == len(all_at_once)
    assert _gap_rows(gaps) == _gap_rows(all_at_once)

    first_and_last = set()
    vessels = defaultdict(list)
    for t in raw_tracks:
        vessels[t["vessel_id"]].append(
            (
                t["start_date_id"],
                t["start_time_id"],
                t["end_date_id"],
                t["end_time_id"],
                t["ais_traj_id"],
                t["ais_stop_id"],
            )
        )
    for vessel_id, spans in vessels.items():
        first_and_last.add((vessel_id, *min(spans)))
        first_and_last.add((vessel_id, *max(spans, key=lambda s: (s[2], s[3]))))
    staging = con.duckdb.execute(
        "SELECT vessel_id, start_date_id, start_time_id, end_date_id, end_time_id, "
        "ais_traj_id, ais_stop_id FROM lakehouse.staging.cross_day_gap"
    ).fetchall()
    assert len(staging) == len(set(staging))
    assert set(staging) == first_and_last


def test_loading_a_day_twice_is_refused(tracks: pa.Table):
    _, con = _load_day_by_day(tracks, [20260311, 20260312])

    for date_id in [20260311, 20260312]:
        with pytest.raises(ValueError, match="already loaded"):
            StagingTable(con).validate_date_id(date_id)  # type: ignore[arg-type]


def test_skipping_a_day_is_refused(tracks: pa.Table):
    _, con = _load_day_by_day(tracks, [20260311])
    data = tracks.filter(pc.equal(tracks["start_date_id"], pa.scalar(20260313)))

    with pytest.raises(ValueError, match="not consecutive"):
        StagingTable(con).validate_date_id(20260313)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="No consecutive dates"):
        StagingTable(con).merge_into(data)  # type: ignore[arg-type]


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_row_order_of_the_tracks_does_not_matter(
    tracks: pa.Table, all_at_once: pa.Table, seed: int
):
    indices = list(range(len(tracks)))
    random.Random(seed).shuffle(indices)

    gaps = transform_traj_to_gap.transform(tracks.take(indices))

    assert _gap_rows(gaps) == _gap_rows(all_at_once)
