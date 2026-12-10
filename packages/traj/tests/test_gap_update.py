"""
The gap update, on the sampled tracks of tests/data/gaps loaded into an
in-memory lakehouse one day at a time, in many orders.

The gaps must be the gaps between consecutive tracks of each vessel that start
in the same run of covered days, and nothing else. After every update that
holds for the gaps that span no pending day; once no day is pending, for all.
"""

import itertools
import random
from collections import defaultdict
from datetime import date, datetime, timedelta
from itertools import pairwise
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from aau_ais_schema.exceptions import LoadError

from aau_ais_traj import gap_update, load_gap_fact, transform_traj_to_gap
from tests.fakes import FakeLakehouse, fake_load

DATA = Path(__file__).parent / "data" / "gaps"
DAYS = [20260310, 20260311, 20260312, 20260313]
GAP_TYPES = {
    ("in motion", "in motion"): "tt",
    ("in motion", "stationary"): "ts",
    ("stationary", "in motion"): "st",
    ("stationary", "stationary"): "ss",
}


@pytest.fixture(scope="module")
def sample() -> pa.Table:
    return duckdb.read_parquet((DATA / "tracks.parquet").as_posix()).to_arrow_table()


@pytest.fixture
def lakehouse(sample: pa.Table) -> FakeLakehouse:
    return FakeLakehouse(sample)


def _sorted(gaps) -> list[tuple]:
    return sorted(gaps, key=lambda g: tuple(-1 if v is None else v for v in g))


def _timestamp(date_id: int, time_id: int) -> datetime:
    return datetime.strptime(f"{date_id:08d}{time_id:06d}", "%Y%m%d%H%M%S")


def _loaded_tracks(lakehouse: FakeLakehouse) -> list[dict]:
    q = """
select vessel_id, ais_traj_id, null::uinteger as ais_stop_id, 'in motion' as type,
    start_date_id, start_time_id, end_date_id, end_time_id
from lakehouse.fact.ais_traj_fact
union all
select vessel_id, null::uinteger, ais_stop_id, 'stationary',
    start_date_id, start_time_id, end_date_id, end_time_id
from lakehouse.fact.ais_stop_fact
"""
    return lakehouse.duckdb.execute(q).to_arrow_table().to_pylist()


def _runs(days: list[int]) -> dict[int, int]:
    """The run of consecutive days of each day."""
    runs, run, previous = {}, 0, None
    for day in sorted(days):
        current = datetime.strptime(str(day), "%Y%m%d").date()
        if previous is not None and (current - previous).days != 1:
            run += 1
        runs[day] = run
        previous = current
    return runs


def _gap(vessel_id, start_track, end_track) -> tuple:
    start = _timestamp(start_track["end_date_id"], start_track["end_time_id"])
    end = _timestamp(end_track["start_date_id"], end_track["start_time_id"])
    return (
        vessel_id,
        start_track["ais_traj_id"],
        start_track["ais_stop_id"],
        end_track["ais_traj_id"],
        end_track["ais_stop_id"],
        start_track["end_date_id"],
        start_track["end_time_id"],
        end_track["start_date_id"],
        end_track["start_time_id"],
        GAP_TYPES[(start_track["type"], end_track["type"])],
        int((end - start).total_seconds()),
    )


def _expected(lakehouse: FakeLakehouse) -> list[tuple]:
    """The gaps between the loaded tracks, built in Python."""
    tracks = _loaded_tracks(lakehouse)
    runs = _runs(gap_update.covered_days(lakehouse))  # type: ignore[arg-type]
    vessels = defaultdict(list)
    for t in tracks:
        if t["start_date_id"] in runs:
            vessels[t["vessel_id"]].append(t)

    expected = []
    for vessel_id, vessel_tracks in vessels.items():
        vessel_tracks.sort(
            key=lambda t: (
                _timestamp(t["start_date_id"], t["start_time_id"]),
                _timestamp(t["end_date_id"], t["end_time_id"]),
            )
        )
        for prev, next in pairwise(vessel_tracks):
            same_run = runs[prev["start_date_id"]] == runs[next["start_date_id"]]
            if same_run:
                expected.append(_gap(vessel_id, prev, next))
    return _sorted(expected)


def _actual(lakehouse: FakeLakehouse) -> list[tuple]:
    return _sorted(
        (
            g["vessel_id"],
            g["start_traj_id"],
            g["start_stop_id"],
            g["end_traj_id"],
            g["end_stop_id"],
            g["start_date_id"],
            g["start_time_id"],
            g["end_date_id"],
            g["end_time_id"],
            g["gap_type"],
            g["seconds"],
        )
        for g in lakehouse.gaps()
    )


def _assert_settled_gaps_are_correct(lakehouse: FakeLakehouse) -> None:
    """
    The gaps whose days (from the day they start to the day they end) are none
    of them pending are exactly as expected.
    """
    pending = set(gap_update.pending_days(lakehouse))  # type: ignore[arg-type]

    def settled(gaps):
        return [g for g in gaps if not any(g[5] <= d <= g[7] for d in pending)]

    assert settled(_actual(lakehouse)) == settled(_expected(lakehouse))


def _update(lakehouse: FakeLakehouse, date_id: int) -> None:
    gap_update.update_day(lakehouse, date_id, load=fake_load)  # type: ignore[arg-type]
    _assert_settled_gaps_are_correct(lakehouse)


def _update_pending(lakehouse: FakeLakehouse) -> None:
    gap_update.update_pending(lakehouse, load=fake_load)  # type: ignore[arg-type]
    assert gap_update.pending_days(lakehouse) == []  # type: ignore[arg-type]
    assert _actual(lakehouse) == _expected(lakehouse)


def test_sample_gives_gaps(lakehouse: FakeLakehouse):
    for day in DAYS:
        lakehouse.load_tracks(day)
    _update_pending(lakehouse)

    assert len(_actual(lakehouse)) == 296


def test_covered_days_and_islands(lakehouse: FakeLakehouse):
    for day in [20260310, 20260311, 20260313]:
        lakehouse.load_tracks(day)

    days = gap_update.covered_days(lakehouse)  # type: ignore[arg-type]
    assert days == [20260310, 20260311, 20260313]
    assert gap_update.island(days, 20260311) == (20260310, 20260311)
    assert gap_update.island(days, 20260313) == (20260313, 20260313)
    with pytest.raises(ValueError, match="not covered"):
        gap_update.island(days, 20260312)


@pytest.mark.parametrize(
    "order",
    list(itertools.permutations(DAYS)),
    ids=lambda order: "-".join(str(d)[-2:] for d in order),
)
def test_loading_and_updating_one_day_at_a_time_in_any_order(
    lakehouse: FakeLakehouse, order: list[int]
):
    for day in order:
        lakehouse.load_tracks(day)
        assert gap_update.pending_days(lakehouse) == [day]  # type: ignore[arg-type]
        _update(lakehouse, day)

    assert gap_update.pending_days(lakehouse) == []  # type: ignore[arg-type]
    assert _actual(lakehouse) == _expected(lakehouse)


@pytest.mark.parametrize("seed", range(8))
def test_updating_the_pending_days_in_any_order(lakehouse: FakeLakehouse, seed: int):
    rng = random.Random(seed)
    loaded = rng.sample(DAYS, k=2)
    for day in loaded:
        lakehouse.load_tracks(day)
    for day in rng.sample(loaded, k=len(loaded)):
        _update(lakehouse, day)

    rest = [d for d in DAYS if d not in loaded]
    for day in rest:
        lakehouse.load_tracks(day)
    for day in rng.sample(rest, k=len(rest)):
        _update(lakehouse, day)

    assert _actual(lakehouse) == _expected(lakehouse)


def test_no_gap_crosses_a_day_that_is_not_loaded(lakehouse: FakeLakehouse):
    for day in [20260310, 20260311, 20260313]:
        lakehouse.load_tracks(day)
    _update_pending(lakehouse)

    gaps = _actual(lakehouse)
    assert gaps
    assert not [g for g in gaps if g[5] <= 20260311 and g[7] >= 20260313]

    lakehouse.load_tracks(20260312)
    _update_pending(lakehouse)
    assert [g for g in _actual(lakehouse) if g[5] <= 20260311 and g[7] >= 20260313]


def test_a_day_that_joins_two_runs_bridges_vessels_without_tracks_on_it(
    lakehouse: FakeLakehouse,
):
    for day in [20260310, 20260312, 20260313]:
        lakehouse.load_tracks(day)
    _update_pending(lakehouse)
    lakehouse.load_tracks(20260311)
    before = set(_actual(lakehouse))
    _update_pending(lakehouse)

    on_day = {
        t["vessel_id"]
        for t in _loaded_tracks(lakehouse)
        if t["start_date_id"] == 20260311
    }
    bridged = [
        g
        for g in set(_actual(lakehouse)) - before
        if g[0] not in on_day and g[5] < 20260311 < g[7]
    ]
    assert bridged


@pytest.mark.parametrize("reloaded", [20260311, 20260313])
def test_a_reloaded_day_replaces_the_gaps_of_its_tracks(
    lakehouse: FakeLakehouse, reloaded: int
):
    for day in DAYS:
        lakehouse.load_tracks(day)
    _update_pending(lakehouse)

    tracks = _loaded_tracks(lakehouse)
    days_of = defaultdict(set)
    for t in tracks:
        days_of[t["vessel_id"]].add(t["start_date_id"])
    vessel = min(v for v, days in days_of.items() if days == set(DAYS))

    lakehouse.load_tracks(reloaded, without=(vessel,))
    assert gap_update.pending_days(lakehouse) == [reloaded]  # type: ignore[arg-type]
    _update_pending(lakehouse)

    assert not [
        g for g in _actual(lakehouse) if g[0] == vessel and reloaded in (g[5], g[7])
    ]


def test_the_lookback_windows_cover_the_island_before_the_day_once():
    windows = list(gap_update._windows_before(20260601, 20250101))

    days = []
    for start, end in windows:
        day = gap_update._to_date(start)
        while gap_update._to_date_id(day) <= end:
            days.append(gap_update._to_date_id(day))
            day += timedelta(days=1)
    assert sorted(days) == sorted(set(days))
    assert min(days) == 20250101 and max(days) == 20260531
    assert len(days) == (date(2026, 5, 31) - date(2025, 1, 1)).days + 1
    assert windows[0] == (20260531, 20260531)
    assert list(gap_update._windows_before(20260601, 20260601)) == []
    assert list(gap_update._windows_before(20260601, 20260530)) == [
        (20260531, 20260531),
        (20260530, 20260530),
    ]


def test_an_updated_day_is_refused(lakehouse: FakeLakehouse):
    lakehouse.load_tracks(20260310)
    _update_pending(lakehouse)

    with pytest.raises(LoadError, match="already been loaded"):
        gap_update.update_day(lakehouse, 20260310, load=fake_load)  # type: ignore[arg-type]


def test_a_day_that_is_not_loaded_is_refused(lakehouse: FakeLakehouse):
    lakehouse.load_tracks(20260310)

    with pytest.raises(ValueError, match="not covered"):
        gap_update.update_day(lakehouse, 20260311, load=fake_load)  # type: ignore[arg-type]


def test_an_update_that_fails_after_the_ingest_is_repaired_by_the_next(
    lakehouse: FakeLakehouse, monkeypatch: pytest.MonkeyPatch
):
    for day in DAYS:
        lakehouse.load_tracks(day)
    _update_pending(lakehouse)
    lakehouse.load_tracks(20260311)

    def fail(*_, **__):
        raise RuntimeError("lost the connection")

    with monkeypatch.context() as m:
        m.setattr(load_gap_fact, "delete_replaced", fail)
        with pytest.raises(RuntimeError, match="lost the connection"):
            gap_update.update_day(lakehouse, 20260311, load=fake_load)  # type: ignore[arg-type]

    assert gap_update.pending_days(lakehouse) == [20260311]  # type: ignore[arg-type]
    gaps = _actual(lakehouse)
    assert len(gaps) > len(set(gaps)), "the gaps of the failed update are kept"
    _update_pending(lakehouse)


def test_an_update_that_fails_before_the_ingest_reports_its_error(
    lakehouse: FakeLakehouse, monkeypatch: pytest.MonkeyPatch
):
    lakehouse.load_tracks(20260310)

    def fail(*_, **__):
        raise RuntimeError("no spatial extension")

    with monkeypatch.context() as m:
        m.setattr(transform_traj_to_gap, "transform", fail)
        with pytest.raises(RuntimeError, match="no spatial extension"):
            gap_update.update_day(lakehouse, 20260310, load=fake_load)  # type: ignore[arg-type]

    assert gap_update.pending_days(lakehouse) == [20260310]  # type: ignore[arg-type]
    _update_pending(lakehouse)


def test_reset_then_updating_rebuilds_the_gaps_without_looking_ahead(
    lakehouse: FakeLakehouse, monkeypatch: pytest.MonkeyPatch
):
    for day in [20260312, 20260310, 20260313, 20260311]:
        lakehouse.load_tracks(day)
        _update_pending(lakehouse)
    gaps = _actual(lakehouse)

    gap_update.reset(lakehouse)  # type: ignore[arg-type]
    assert _actual(lakehouse) == []
    assert gap_update.pending_days(lakehouse) == DAYS  # type: ignore[arg-type]

    track_ends = gap_update._track_ends
    looked_ahead = []

    def spy(con, min_date_id, max_date_id, last, vessels):
        if not last:
            looked_ahead.append((min_date_id, max_date_id))
        return track_ends(con, min_date_id, max_date_id, last, vessels)

    monkeypatch.setattr(gap_update, "_track_ends", spy)
    _update_pending(lakehouse)

    assert _actual(lakehouse) == gaps
    assert looked_ahead == []
