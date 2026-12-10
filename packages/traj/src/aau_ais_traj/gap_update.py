"""
Creates the gaps between the tracks (trajectories and stops) of each vessel
from the trajectory and stop facts alone, one day at a time and in any order
of days.

A day is covered when its trajectories and stops are loaded, and a day is
always loaded whole. The covered days next to each other form islands. A gap
joins two consecutive tracks of a vessel, and exists only when both tracks
start in the same island: no gap crosses a day that is not covered.

Each gap belongs to the day of the track it ends at. A day is pending when it
is covered and has not been updated since its tracks were loaded. The gaps
that span no pending day (from the day they start to the day they end) are
always correct; the others are completed or replaced when the pending days are
updated.

Updating day X recomputes, for every affected vessel, the gaps between its
last track before X in the island (A), its tracks on X, and its first track
after X up to the last day of the island that is not pending (B), and replaces
the vessel's gaps that end at a track after A, up to and including B (or up to
the end of X, without B). The gaps that end on pending days after X are left
to the update of those days. The affected vessels are:

- the vessels with tracks on X,
- the vessels with a track on both sides of X (X may have joined two islands),
- when X has been updated before, the vessels with gaps that start or end on X
  (the tracks of X may have changed).

The days can be updated in any order, but one at a time. Updating the days in
ascending order (as after reset) never looks after the day being updated.
"""

import logging
from collections.abc import Callable, Iterator
from datetime import date, datetime, timedelta

import pyarrow as pa
from aau_ais_schema import IngestionContext, LoadContext
from adbc_driver_manager.dbapi import Connection
from pyarrow import Table

from aau_ais_traj import (
    JINJA_ENV,
    extract_traj_to_gap,
    load_gap_fact,
    transform_traj_to_gap,
)

logger = logging.getLogger(__name__)

GAP_FACT = "lakehouse.fact.ais_gap_fact"
SRC_ID_PREFIX = "ais-gap-"
LOOKBACK_DAYS = (1, 7, 30, 365)
KEY_FACTOR = 1_000_000

VESSELS_TABLE = "gap_update_vessels"
KEYS_TABLE = "gap_update_keys"
BOUNDS_TABLE = "gap_update_bounds"

Loader = Callable[[IngestionContext, Table], None]

Track = tuple[int | None, int | None, int, int]
"""(ais_traj_id, ais_stop_id, start_date_id, start_time_id)"""


def _to_date(date_id: int) -> date:
    return datetime.strptime(str(date_id), "%Y%m%d").date()


def _to_date_id(day: date) -> int:
    return int(day.strftime("%Y%m%d"))


def _shift(date_id: int, days: int) -> int:
    return _to_date_id(_to_date(date_id) + timedelta(days=days))


def _key(date_id: int, time_id: int) -> int:
    return date_id * KEY_FACTOR + time_id


def covered_days(con: Connection) -> list[int]:
    """The days whose trajectories and stops are loaded, ascending."""
    q = """
select start_date_id from lakehouse.fact.ais_traj_fact
intersect
select start_date_id from lakehouse.fact.ais_stop_fact
order by 1;
"""
    with con.cursor() as curs:
        return [row[0] for row in curs.execute(q).fetchall()]


def island(days: list[int], date_id: int) -> tuple[int, int]:
    """The first and the last day of the run of consecutive days with date_id."""
    covered = set(days)
    if date_id not in covered:
        raise ValueError(f"{date_id} is not covered")

    first = date_id
    while (previous := _shift(first, -1)) in covered:
        first = previous
    last = date_id
    while (following := _shift(last, 1)) in covered:
        last = following
    return first, last


def pending_days(con: Connection) -> list[int]:
    """
    The covered days that have not been updated since their tracks were loaded:
    no successful gap load of the day has a later load_id than the trajectory
    and stop loads of the day. Ascending.
    """
    q = f"""
with traj as (
    select start_date_id as date_id, max(load_id) as load_id
    from lakehouse.fact.ais_traj_fact
    group by 1
), stop as (
    select start_date_id as date_id, max(load_id) as load_id
    from lakehouse.fact.ais_stop_fact
    group by 1
), tracks as (
    select date_id, greatest(traj.load_id, stop.load_id) as load_id
    from traj
        inner join stop using (date_id)
), gaps as (
    select
        split_part(src_id, '-', 3)::uinteger    as date_id,
        max(load_id)                            as load_id
    from dim.load_dim
    where dst_tbl = '{GAP_FACT}'
        and src_id like '{SRC_ID_PREFIX}%'
        and not failed
        and not deleted
    group by 1
)
select tracks.date_id
from tracks
    left join gaps using (date_id)
where gaps.load_id is null
    or gaps.load_id < tracks.load_id
order by 1;
"""
    with con.cursor() as curs:
        return [row[0] for row in curs.execute(q).fetchall()]


def _track_load_id(con: Connection, date_id: int) -> int:
    q = """
select greatest(
    (select max(load_id) from lakehouse.fact.ais_traj_fact where start_date_id = $1),
    (select max(load_id) from lakehouse.fact.ais_stop_fact where start_date_id = $1)
);
"""
    with con.cursor() as curs:
        return curs.execute(q, parameters=[date_id]).fetchall()[0][0]


def _is_updated(con: Connection, date_id: int) -> bool:
    q = f"""
select exists (
    select 1
    from dim.load_dim
    where dst_tbl = '{GAP_FACT}'
        and split_part(src_id, '-', 3) = $1::varchar
        and src_id like '{SRC_ID_PREFIX}%'
        and not failed
        and not deleted
);
"""
    with con.cursor() as curs:
        return curs.execute(q, parameters=[date_id]).fetchall()[0][0]


def _vessels_on(con: Connection, date_id: int) -> set[int]:
    q = """
select vessel_id from lakehouse.fact.ais_traj_fact where start_date_id = $1
union
select vessel_id from lakehouse.fact.ais_stop_fact where start_date_id = $1;
"""
    with con.cursor() as curs:
        return {row[0] for row in curs.execute(q, parameters=[date_id]).fetchall()}


def _vessels_with_gaps_on(con: Connection, date_id: int) -> set[int]:
    q = f"""
select distinct vessel_id
from {GAP_FACT}
where end_date_id = $1
    or start_date_id between $1 and $2;
"""
    with con.cursor() as curs:
        rows = curs.execute(q, parameters=[date_id, _shift(date_id, 1)]).fetchall()
        return {row[0] for row in rows}


def _ingest(con: Connection, table_name: str, tbl: Table) -> None:
    with con.cursor() as curs:
        curs.adbc_ingest(table_name, tbl, mode="replace", temporary=True)


def _track_ends(
    con: Connection,
    min_date_id: int,
    max_date_id: int,
    last: bool,
    vessels: set[int] | None,
) -> dict[int, Track]:
    """The last (or first) track of each vessel in [min_date_id; max_date_id]."""
    if vessels is not None:
        if not vessels:
            return {}
        _ingest(
            con,
            VESSELS_TABLE,
            pa.table({"vessel_id": pa.array(sorted(vessels), type=pa.uint32())}),
        )
    q = JINJA_ENV.get_template("gap_track_ends.sql.jinja2").render(
        vessels=VESSELS_TABLE if vessels is not None else None, last=last
    )
    with con.cursor() as curs:
        rows = curs.execute(q, parameters=[min_date_id, max_date_id]).fetchall()
        return {row[0]: (row[1], row[2], row[3], row[4]) for row in rows}


def _windows_before(date_id: int, first_day: int) -> Iterator[tuple[int, int]]:
    """Ever wider windows of days before date_id, back to first_day."""
    end = _shift(date_id, -1)
    for days in (*LOOKBACK_DAYS, None):
        if end < first_day:
            return
        start = first_day if days is None else max(first_day, _shift(date_id, -days))
        if start <= end:
            yield start, end
        end = _shift(start, -1)


def _last_tracks_before(
    con: Connection, date_id: int, first_day: int, vessels: set[int]
) -> dict[int, Track]:
    """
    The last track of each vessel that starts before date_id and not before
    first_day, searched in ever wider windows of days.
    """
    found: dict[int, Track] = {}
    remaining = set(vessels)
    for start, end in _windows_before(date_id, first_day):
        if not remaining:
            break
        tracks = _track_ends(con, start, end, last=True, vessels=remaining)
        found |= tracks
        remaining -= tracks.keys()
    return found


def _keys_table(tracks: list[Track]) -> Table:
    return pa.table(
        {
            "ais_traj_id": pa.array([t[0] for t in tracks], type=pa.uint32()),
            "ais_stop_id": pa.array([t[1] for t in tracks], type=pa.uint32()),
        }
    )


def _bounds_table(
    vessels: set[int],
    before: dict[int, Track],
    after: dict[int, Track],
    date_id: int,
) -> Table:
    """
    Per vessel, the replaced gaps: those that end after the start of the last
    track before (or the start of date_id) up to the start of the first track
    after (or the end of date_id).
    """
    day_start = _key(date_id, 0) - 1
    day_end = _key(date_id, 235959)
    ordered = sorted(vessels)
    lower = [
        _key(before[v][2], before[v][3]) if v in before else day_start for v in ordered
    ]
    upper = [_key(after[v][2], after[v][3]) if v in after else day_end for v in ordered]
    return pa.table(
        {
            "vessel_id": pa.array(ordered, type=pa.uint32()),
            "lower_key": pa.array(lower, type=pa.int64()),
            "upper_key": pa.array(upper, type=pa.int64()),
        }
    )


def update_day(
    con: Connection, date_id: int, load: Loader = load_gap_fact.load
) -> None:
    """
    Creates the gaps that end at the tracks of date_id, and the gaps that the
    tracks of date_id add, change or close elsewhere in its island, replacing
    the gaps they make obsolete. Commits. Refuses a day that is not covered, and
    a day already updated since its tracks were loaded.

    The new gaps are ingested before the replaced gaps are deleted. Should the
    update fail in between, the day stays pending, and updating it again
    deletes the gaps of the failed update too.
    """
    days = covered_days(con)
    first_day, last_day = island(days, date_id)
    pending = set(pending_days(con))
    updated_after = [d for d in days if date_id < d <= last_day and d not in pending]
    src_id = f"{SRC_ID_PREFIX}{date_id}-{_track_load_id(con, date_id)}"
    updated_before = _is_updated(con, date_id)
    logger.info(
        "Updating the gaps of %s in the island [%s; %s] as %s",
        date_id,
        first_day,
        last_day,
        src_id,
    )
    if updated_after:
        logger.info("Days after it are up to date until %s", updated_after[-1])

    with LoadContext(src_id, GAP_FACT, con) as ctx:
        on_day = _vessels_on(con, date_id)
        touched = _vessels_with_gaps_on(con, date_id) if updated_before else set()
        after: dict[int, Track] = {}
        if updated_after:
            after = _track_ends(
                con, _shift(date_id, 1), updated_after[-1], last=False, vessels=None
            )
        before = _last_tracks_before(
            con, date_id, first_day, on_day | touched | after.keys()
        )
        bridged = {v for v in after if v in before}
        vessels = on_day | touched | bridged
        before = {v: t for v, t in before.items() if v in vessels}
        after = {v: t for v, t in after.items() if v in vessels}
        logger.info(
            "%s vessels on the day, %s with gaps on the day, %s bridged over it",
            len(on_day),
            len(touched),
            len(bridged - on_day),
        )

        tracks = extract_traj_to_gap.extract(con, date_id)
        neighbours = [*before.values(), *after.values()]
        if neighbours:
            _ingest(con, KEYS_TABLE, _keys_table(neighbours))
            neighbour_tracks = extract_traj_to_gap.extract_keys(
                con, KEYS_TABLE, first_day, last_day
            )
            tracks = pa.concat_tables(
                [tracks, neighbour_tracks], promote_options="permissive"
            )

        gaps = transform_traj_to_gap.transform(tracks)
        logger.info("%s gaps from %s tracks", len(gaps), len(tracks))
        if len(gaps) > 0:
            load(ctx, gaps)
        else:
            ctx.ingest_started()
            ctx.ingest_stopped()

        _ingest(con, BOUNDS_TABLE, _bounds_table(vessels, before, after, date_id))
        last_end_day = max([date_id, *(t[2] for t in after.values())])
        load_gap_fact.delete_replaced(con, BOUNDS_TABLE, ctx.id, date_id, last_end_day)
        con.commit()


def update_pending(con: Connection, load: Loader = load_gap_fact.load) -> list[int]:
    """Updates the pending days, one at a time. Returns the days updated."""
    days = pending_days(con)
    for date_id in days:
        update_day(con, date_id, load)
    return days


def reset(con: Connection) -> None:
    """
    Deletes every gap and marks every gap load deleted, so that every covered
    day is pending: updating them rebuilds the gaps from the facts. Commits.
    """
    with con.cursor() as curs:
        curs.execute(
            f"update dim.load_dim set deleted = true where dst_tbl = '{GAP_FACT}';"
        ).fetchall()
    con.commit()
    with con.cursor() as curs:
        curs.execute(f"delete from {GAP_FACT};").fetchall()
    con.commit()
