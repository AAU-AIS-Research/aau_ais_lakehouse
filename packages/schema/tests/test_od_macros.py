"""Tests for the origin-destination macros in migration ``v008_create_od_macros.sql``.

The macros are loaded into an in-memory DuckDB in which ``ais`` and
``lakehouse`` are attached as empty in-memory catalogs holding only the
columns the macros read. No warehouse connection is needed.

Hand-written scenarios pin down the counting rules (direction, revisits,
filters, flags). Randomised scenarios compare the macros with an independent
Python implementation of the same rules. The quadkey helpers are checked
against a plain Python quadkey encoder.
"""

from __future__ import annotations

import itertools
import random
import statistics
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from importlib import resources

import duckdb
import pytest

MACROS_SQL = resources.files("aau_ais_schema").joinpath(
    "sql", "migrations", "v008_create_od_macros.sql"
)

VESSEL_TYPES = {1: "cargo", 2: "tanker", 3: "fishing"}
TRANSPONDER_TYPES = {1: "class a", 2: "class b"}
TRAJ_TYPES = {1: "in motion", 2: "stationary"}

# A level-14 cell and its eight ring-1 neighbours, as found in the warehouse.
CENTER = "quadkey:12020113203322"
RING_1 = {
    "quadkey:12020113203231",
    "quadkey:12020113203320",
    "quadkey:12020113203321",
    "quadkey:12020113203233",
    "quadkey:12020113203323",
    "quadkey:12020113221011",
    "quadkey:12020113221100",
    "quadkey:12020113221101",
}

O, D, X = "quadkey:0", "quadkey:1", "quadkey:2"


# --------------------------------------------------------------------------- #
# Test data model and database setup
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class Traj:
    """A trajectory as the ordered list of cells it visits."""

    traj_id: int
    vessel_id: int
    cells: tuple[str, ...]
    dates: tuple[int, ...] | None = None  # entry_date_id per visit
    seconds: tuple[int, ...] | None = (
        None  # entry time per visit, seconds after midnight
    )
    vessel_type: str = "cargo"
    transponder_type: str = "class a"
    flag: str = "DK"
    traj_type: str = "in motion"
    grid_type_id: int = 1

    def visit_dates(self) -> tuple[int, ...]:
        return self.dates or (20260115,) * len(self.cells)

    def visit_seconds(self) -> tuple[int, ...]:
        # by default a visit every ten minutes
        return self.seconds or tuple(600 * i for i in range(len(self.cells)))

    def visit_epochs(self) -> tuple[int, ...]:
        return tuple(
            _epoch(d, s) for d, s in zip(self.visit_dates(), self.visit_seconds())
        )


def _epoch(date_id: int, seconds: int) -> int:
    day = datetime.strptime(str(date_id), "%Y%m%d")
    return int(day.timestamp()) + seconds  # naive: only differences are used


def _time_id(seconds: int) -> int:
    return seconds // 3600 * 10000 + seconds // 60 % 60 * 100 + seconds % 60


Durations = tuple[int | None, int | None, float | None, float | None]
NO_DURATIONS: Durations = (None, None, None, None)


def _summarise(durations: list[int]) -> Durations:
    """min, max, avg and median of per-trajectory durations, as the macros return them."""
    if not durations:
        return NO_DURATIONS
    return (
        min(durations),
        max(durations),
        statistics.fmean(durations),
        float(statistics.median(durations)),
    )


@dataclass
class Filters:
    direction: str = "->"
    from_date_id: int | None = None
    to_date_id: int | None = None
    vessel_types: list[str] | None = None
    transponder_types: list[str] | None = None
    flag_nations: list[str] | None = None

    def sql_args(self) -> tuple[str, list]:
        """Named macro arguments, bound as parameters."""
        names = [
            "direction",
            "from_date_id",
            "to_date_id",
            "vessel_types",
            "transponder_types",
            "flag_nations",
        ]
        args, params = [], []
        for name in names:
            value = getattr(self, name)
            if value is not None:
                args.append(f"{name} := ?")
                params.append(value)
        return "".join(f", {a}" for a in args), params


@dataclass
class OdDb:
    con: duckdb.DuckDBPyConnection
    cells: list[str] = field(default_factory=list)

    def counts(
        self, origin: str, destinations: list[str], filters: Filters | None = None
    ) -> dict[str, tuple[int, int]]:
        extra, params = (filters or Filters()).sql_args()
        rows = self.con.execute(
            f"""
            SELECT destination_cell_id, no_vessels, no_trajectories
            FROM ais.main.od_vessel_counts(?, ?::VARCHAR[]{extra})
            """,
            [origin, destinations, *params],
        ).fetchall()
        return {r[0]: (r[1], r[2]) for r in rows}

    def count(
        self, origin: str, destination: str, filters: Filters | None = None
    ) -> tuple[int, int]:
        extra, params = (filters or Filters()).sql_args()
        rows = self.con.execute(
            f"""
            SELECT origin_cell_id, destination_cell_id, no_vessels, no_trajectories
            FROM ais.main.od_vessel_count(?, ?{extra})
            """,
            [origin, destination, *params],
        ).fetchall()
        assert len(rows) == 1
        assert rows[0][:2] == (origin, destination)
        return rows[0][2], rows[0][3]

    def durations(
        self, origin: str, destinations: list[str], filters: Filters | None = None
    ) -> dict[str, Durations]:
        extra, params = (filters or Filters()).sql_args()
        rows = self.con.execute(
            f"""
            SELECT destination_cell_id, min_duration_seconds, max_duration_seconds,
                   avg_duration_seconds, median_duration_seconds
            FROM ais.main.od_vessel_counts(?, ?::VARCHAR[]{extra})
            """,
            [origin, destinations, *params],
        ).fetchall()
        return {r[0]: tuple(r[1:]) for r in rows}  # type: ignore[misc]

    def corridor_durations(
        self, origin: str, destination: str, filters: Filters | None = None
    ) -> dict[str, Durations]:
        extra, params = (filters or Filters()).sql_args()
        rows = self.con.execute(
            f"""
            SELECT grid_cell_id, min_duration_seconds, max_duration_seconds,
                   avg_duration_seconds, median_duration_seconds
            FROM ais.main.od_vessel_corridor(?, ?{extra})
            """,
            [origin, destination, *params],
        ).fetchall()
        return {r[0]: tuple(r[1:]) for r in rows}  # type: ignore[misc]

    def rings(
        self, origin: str, rings: int | None = None, filters: Filters | None = None
    ) -> list[tuple]:
        extra, params = (filters or Filters()).sql_args()
        ring_arg = ", rings := ?" if rings is not None else ""
        ring_param = [rings] if rings is not None else []
        return self.con.execute(
            f"""
            SELECT ring, origin_cell_id, destination_cell_id, no_vessels, no_trajectories
            FROM ais.main.od_vessel_count_rings(?{ring_arg}{extra})
            """,
            [origin, *ring_param, *params],
        ).fetchall()

    def corridor(
        self, origin: str, destination: str, filters: Filters | None = None
    ) -> dict[str, tuple[int, int]]:
        extra, params = (filters or Filters()).sql_args()
        rows = self.con.execute(
            f"""
            SELECT origin_cell_id, destination_cell_id, grid_cell_id,
                   no_vessels, no_trajectories
            FROM ais.main.od_vessel_corridor(?, ?{extra})
            """,
            [origin, destination, *params],
        ).fetchall()
        assert {r[:2] for r in rows} <= {(origin, destination)}
        cells = {r[2]: (r[3], r[4]) for r in rows}
        assert len(cells) == len(rows), "duplicate cells"
        return cells


def _create_db(trajs: list[Traj], extra_cells: Sequence[str] = ()) -> OdDb:
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS ais")
    con.execute("ATTACH ':memory:' AS lakehouse")
    con.execute("CREATE SCHEMA ais.dim")
    con.execute("CREATE SCHEMA lakehouse.fact")

    cells = sorted({c for t in trajs for c in t.cells} | set(extra_cells))
    cell_sk = {c: i for i, c in enumerate(cells, start=1)}

    con.execute(
        "CREATE TABLE ais.dim.grid_cell_dim (grid_cell_sk UBIGINT, grid_cell_id VARCHAR)"
    )
    if cell_sk:
        con.executemany(
            "INSERT INTO ais.dim.grid_cell_dim VALUES (?, ?)",
            [(sk, c) for c, sk in cell_sk.items()],
        )
    for table, id_col, name_col, values in [
        ("traj_type_dim", "traj_type_id", "traj_type", TRAJ_TYPES),
        ("vessel_type_dim", "vessel_type_id", "vessel_type", VESSEL_TYPES),
        (
            "transponder_type_dim",
            "transponder_type_id",
            "transponder_type",
            TRANSPONDER_TYPES,
        ),
    ]:
        con.execute(
            f"CREATE TABLE ais.dim.{table} ({id_col} USMALLINT, {name_col} VARCHAR)"
        )
        con.executemany(
            f"INSERT INTO ais.dim.{table} VALUES (?, ?)", list(values.items())
        )

    con.execute(
        """
        CREATE TABLE lakehouse.fact.ais_traj_grid_fact (
            ais_traj_id         UINTEGER,
            vessel_id           UINTEGER,
            traj_type_id        USMALLINT,
            vessel_type_id      USMALLINT,
            transponder_type_id USMALLINT,
            grid_type_id        USMALLINT,
            grid_cell_sk        UBIGINT,
            cell_seq            UINTEGER,
            entry_date_id       UINTEGER,
            entry_time_id       UINTEGER
        )
        """
    )
    con.execute(
        "CREATE TABLE lakehouse.fact.ais_traj_fact (ais_traj_id UINTEGER, alpha2 VARCHAR)"
    )

    def id_of(mapping: dict[int, str], value: str) -> int:
        return next(k for k, v in mapping.items() if v == value)

    fact_rows = []
    for t in trajs:
        for seq, (cell, date_id, secs) in enumerate(
            zip(t.cells, t.visit_dates(), t.visit_seconds()), start=1
        ):
            fact_rows.append(
                (
                    t.traj_id,
                    t.vessel_id,
                    id_of(TRAJ_TYPES, t.traj_type),
                    id_of(VESSEL_TYPES, t.vessel_type),
                    id_of(TRANSPONDER_TYPES, t.transponder_type),
                    t.grid_type_id,
                    cell_sk[cell],
                    seq,
                    date_id,
                    _time_id(secs),
                )
            )
    if fact_rows:
        con.executemany(
            "INSERT INTO lakehouse.fact.ais_traj_grid_fact VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            fact_rows,
        )
        con.executemany(
            "INSERT INTO lakehouse.fact.ais_traj_fact VALUES (?, ?)",
            [(t.traj_id, t.flag) for t in trajs],
        )

    con.execute(MACROS_SQL.read_text())
    return OdDb(con, cells)


# --------------------------------------------------------------------------- #
# Independent reference implementations
# --------------------------------------------------------------------------- #


def _expected_count(
    trajs: list[Traj], origin: str, destination: str, f: Filters
) -> tuple[int, int]:
    """Count trajectories/vessels from origin to destination, in Python."""
    vessels, traj_ids = set(), set()
    for t in trajs:
        if t.traj_type != "in motion":
            continue
        if f.vessel_types is not None and t.vessel_type not in f.vessel_types:
            continue
        if (
            f.transponder_types is not None
            and t.transponder_type not in f.transponder_types
        ):
            continue
        if f.flag_nations is not None and t.flag not in f.flag_nations:
            continue

        # The date filter applies to each cell visit, not to the trajectory.
        visits = [
            (seq, cell)
            for seq, (cell, date_id) in enumerate(zip(t.cells, t.visit_dates()))
            if (f.from_date_id is None or date_id >= f.from_date_id)
            and (f.to_date_id is None or date_id <= f.to_date_id)
        ]
        o_seqs = [s for s, c in visits if c == origin]
        d_seqs = [s for s, c in visits if c == destination]
        match = {
            "->": lambda o, d: d > o,
            "<-": lambda o, d: d < o,
            "<->": lambda o, d: d != o,
        }[f.direction]
        if any(match(o, d) for o in o_seqs for d in d_seqs):
            vessels.add(t.vessel_id)
            traj_ids.add(t.traj_id)
    return len(vessels), len(traj_ids)


def _expected_corridor(
    trajs: list[Traj], origin: str, destination: str, f: Filters
) -> dict[str, tuple[int, int]]:
    """Cells passed between consecutive origin/destination visits, in Python."""
    vessels: dict[str, set[int]] = {}
    traj_ids: dict[str, set[int]] = {}
    for t in trajs:
        if t.traj_type != "in motion":
            continue
        if f.vessel_types is not None and t.vessel_type not in f.vessel_types:
            continue
        if (
            f.transponder_types is not None
            and t.transponder_type not in f.transponder_types
        ):
            continue
        if f.flag_nations is not None and t.flag not in f.flag_nations:
            continue

        visits = [
            (seq, cell)
            for seq, (cell, date_id) in enumerate(zip(t.cells, t.visit_dates()))
            if (f.from_date_id is None or date_id >= f.from_date_id)
            and (f.to_date_id is None or date_id <= f.to_date_id)
        ]
        ends = [(seq, cell) for seq, cell in visits if cell in (origin, destination)]
        for (s1, c1), (s2, c2) in itertools.pairwise(ends):
            forward = c1 == origin and c2 == destination
            backward = c1 == destination and c2 == origin
            if {"->": forward, "<-": backward, "<->": forward or backward}[f.direction]:
                for seq, cell in visits:
                    if s1 <= seq <= s2:
                        vessels.setdefault(cell, set()).add(t.vessel_id)
                        traj_ids.setdefault(cell, set()).add(t.traj_id)
    return {c: (len(vessels[c]), len(traj_ids[c])) for c in vessels}


def _selected(t: Traj, f: Filters) -> bool:
    return (
        t.traj_type == "in motion"
        and (f.vessel_types is None or t.vessel_type in f.vessel_types)
        and (f.transponder_types is None or t.transponder_type in f.transponder_types)
        and (f.flag_nations is None or t.flag in f.flag_nations)
    )


def _dated_visits(t: Traj, f: Filters) -> list[tuple[int, str, int]]:
    """(seq, cell, entry epoch) of the visits inside the date filter."""
    return [
        (seq, cell, epoch)
        for seq, (cell, date_id, epoch) in enumerate(
            zip(t.cells, t.visit_dates(), t.visit_epochs())
        )
        if (f.from_date_id is None or date_id >= f.from_date_id)
        and (f.to_date_id is None or date_id <= f.to_date_id)
    ]


def _expected_durations(
    trajs: list[Traj], origin: str, destination: str, f: Filters
) -> Durations:
    """Per trajectory the shortest origin -> destination entry gap, summarised."""
    match = {
        "->": lambda o, d: d > o,
        "<-": lambda o, d: d < o,
        "<->": lambda o, d: d != o,
    }[f.direction]
    durations = []
    for t in trajs:
        if not _selected(t, f):
            continue
        visits = _dated_visits(t, f)
        gaps = [
            abs(de - oe)
            for os_, oc, oe in visits
            for ds, dc, de in visits
            if oc == origin and dc == destination and match(os_, ds)
        ]
        if gaps:
            durations.append(min(gaps))
    return _summarise(durations)


def _expected_corridor_durations(
    trajs: list[Traj], origin: str, destination: str, f: Filters
) -> dict[str, Durations]:
    """Per trajectory and corridor cell the shortest gap to the passage's origin entry."""
    per_cell: dict[str, list[int]] = {}
    for t in trajs:
        if not _selected(t, f):
            continue
        visits = _dated_visits(t, f)
        ends = [v for v in visits if v[1] in (origin, destination)]
        shortest: dict[str, int] = {}
        for (s1, c1, e1), (s2, c2, e2) in itertools.pairwise(ends):
            forward = c1 == origin and c2 == destination
            backward = c1 == destination and c2 == origin
            if not {"->": forward, "<-": backward, "<->": forward or backward}[
                f.direction
            ]:
                continue
            origin_epoch = e1 if forward else e2
            for seq, cell, epoch in visits:
                if s1 <= seq <= s2:
                    gap = abs(epoch - origin_epoch)
                    shortest[cell] = min(gap, shortest.get(cell, gap))
        for cell, gap in shortest.items():
            per_cell.setdefault(cell, []).append(gap)
    return {c: _summarise(d) for c, d in per_cell.items()}


def _py_tile_to_quadkey(x: int, y: int, z: int) -> str:
    """Bing Maps tile -> quadkey, written independently of the SQL macro."""
    digits = []
    for i in range(z, 0, -1):
        mask = 1 << (i - 1)
        digit = (1 if x & mask else 0) + (2 if y & mask else 0)
        digits.append(str(digit))
    return "quadkey:" + "".join(digits)


# --------------------------------------------------------------------------- #
# Direction and visit-order rules
# --------------------------------------------------------------------------- #

DIRECTION_TRAJS = [
    Traj(1, 101, (O, D)),  # origin then destination
    Traj(2, 102, (D, O)),  # destination then origin
    Traj(3, 103, (D, O, D)),  # destination on both sides of origin
    Traj(4, 104, (O,)),  # origin only
    Traj(5, 105, (D,)),  # destination only
    Traj(6, 106, (O, X, O)),  # leaves the origin and returns
    Traj(7, 107, (O, X, D)),  # destination reached via another cell
]


@pytest.mark.parametrize(
    ("direction", "expected_trajs"),
    [
        ("->", {1, 3, 7}),
        ("<-", {2, 3}),
        ("<->", {1, 2, 3, 7}),
    ],
)
def test_direction_selects_trajectories_by_visit_order(direction, expected_trajs):
    db = _create_db(DIRECTION_TRAJS)
    n = len(expected_trajs)
    assert db.count(O, D, Filters(direction=direction)) == (n, n)


def test_default_direction_is_origin_to_destination():
    db = _create_db(DIRECTION_TRAJS)
    assert db.count(O, D) == db.count(O, D, Filters(direction="->"))


def test_swapping_cells_mirrors_the_direction():
    db = _create_db(DIRECTION_TRAJS)
    assert db.count(O, D, Filters(direction="->")) == db.count(
        D, O, Filters(direction="<-")
    )


@pytest.mark.parametrize("direction", ["->", "<-", "<->"])
def test_same_cell_counts_only_returning_trajectories(direction):
    db = _create_db(DIRECTION_TRAJS)
    # Only trajectory 6 (O, X, O) leaves the origin and comes back.
    assert db.count(O, O, Filters(direction=direction)) == (1, 1)


@pytest.mark.parametrize("direction", ["", "both", "o_to_d", "=>", None])
def test_invalid_direction_raises(direction):
    db = _create_db(DIRECTION_TRAJS)
    with pytest.raises(duckdb.Error, match="direction must be"):
        db.con.execute(
            "SELECT * FROM ais.main.od_vessel_count(?, ?, direction := ?)",
            [O, D, direction],
        ).fetchall()


def test_invalid_direction_raises_through_rings_macro():
    db = _create_db([Traj(1, 101, (CENTER,))])
    with pytest.raises(duckdb.Error, match="direction must be"):
        db.rings(CENTER, filters=Filters(direction="both"))


def test_repeated_visits_count_trajectory_and_vessel_once():
    db = _create_db([Traj(1, 101, (O, D, O, D, O, D))])
    for direction in ["->", "<-", "<->"]:
        assert db.count(O, D, Filters(direction=direction)) == (1, 1)


def test_vessels_are_counted_distinctly_across_trajectories():
    db = _create_db(
        [
            Traj(1, 101, (O, D)),
            Traj(2, 101, (O, D)),  # same vessel, second trip
            Traj(3, 102, (O, D)),
        ]
    )
    assert db.count(O, D) == (2, 3)


def test_visits_must_be_on_the_same_trajectory():
    # Vessel 101 reaches the origin on one trip and the destination on the next.
    db = _create_db([Traj(1, 101, (O,)), Traj(2, 101, (D,))])
    assert db.count(O, D, Filters(direction="<->")) == (0, 0)


def test_only_in_motion_trajectories_are_counted():
    db = _create_db(
        [
            Traj(1, 101, (O, D)),
            Traj(2, 102, (O, D), traj_type="stationary"),
        ]
    )
    assert db.count(O, D) == (1, 1)


# --------------------------------------------------------------------------- #
# Destinations list
# --------------------------------------------------------------------------- #


def test_one_row_per_destination_including_unvisited_and_unknown_cells():
    db = _create_db([Traj(1, 101, (O, D))], extra_cells=[X])
    unknown = "quadkey:3"  # not in grid_cell_dim at all
    assert db.counts(O, [D, X, unknown]) == {
        D: (1, 1),
        X: (0, 0),
        unknown: (0, 0),
    }


def test_duplicate_destinations_are_returned_once():
    db = _create_db([Traj(1, 101, (O, D))])
    assert db.counts(O, [D, D, D]) == {D: (1, 1)}


def test_empty_destination_list_returns_no_rows():
    db = _create_db([Traj(1, 101, (O, D))])
    assert db.counts(O, []) == {}


def test_unknown_origin_gives_zero_counts():
    db = _create_db([Traj(1, 101, (O, D))])
    assert db.counts("quadkey:3", [D]) == {D: (0, 0)}


def test_single_destination_wrapper_matches_core():
    db = _create_db(DIRECTION_TRAJS)
    for direction in ["->", "<-", "<->"]:
        f = Filters(direction=direction)
        assert db.count(O, D, f) == db.counts(O, [D], f)[D]


def test_origin_column_echoes_the_origin():
    db = _create_db([Traj(1, 101, (O, D))])
    rows = db.con.execute(
        "SELECT DISTINCT origin_cell_id FROM ais.main.od_vessel_counts(?, [?, ?])",
        [O, D, X],
    ).fetchall()
    assert rows == [(O,)]


# --------------------------------------------------------------------------- #
# Filters
# --------------------------------------------------------------------------- #

FILTER_TRAJS = [
    Traj(1, 101, (O, D), vessel_type="cargo", transponder_type="class a", flag="DK"),
    Traj(2, 102, (O, D), vessel_type="tanker", transponder_type="class a", flag="NO"),
    Traj(3, 103, (O, D), vessel_type="fishing", transponder_type="class b", flag="DK"),
    Traj(4, 104, (O, D), vessel_type="cargo", transponder_type="class b", flag="SE"),
]


@pytest.mark.parametrize(
    ("filters", "expected_vessels"),
    [
        (Filters(), 4),
        (Filters(vessel_types=["cargo"]), 2),
        (Filters(vessel_types=["cargo", "tanker"]), 3),
        (Filters(vessel_types=["pilot"]), 0),
        (Filters(transponder_types=["class a"]), 2),
        (Filters(transponder_types=["class a", "class b"]), 4),
        (Filters(flag_nations=["DK"]), 2),
        (Filters(flag_nations=["DK", "NO"]), 3),
        (Filters(flag_nations=["dk"]), 0),  # alpha-2 codes are upper case
        (Filters(vessel_types=["cargo"], transponder_types=["class b"]), 1),
        (Filters(vessel_types=["cargo"], flag_nations=["SE"]), 1),
        (Filters(vessel_types=["tanker"], flag_nations=["DK"]), 0),
    ],
)
def test_attribute_filters(filters, expected_vessels):
    db = _create_db(FILTER_TRAJS)
    assert db.count(O, D, filters) == (expected_vessels, expected_vessels)


def test_null_filters_mean_no_filter():
    db = _create_db(FILTER_TRAJS)
    rows = db.con.execute(
        """
        SELECT no_vessels FROM ais.main.od_vessel_count(
            ?, ?, from_date_id := NULL, to_date_id := NULL, vessel_types := NULL,
            transponder_types := NULL, flag_nations := NULL)
        """,
        [O, D],
    ).fetchall()
    assert rows == [(4,)]


DATE_TRAJS = [
    Traj(1, 101, (O, D), dates=(20260110, 20260110)),
    Traj(2, 102, (O, D), dates=(20260131, 20260201)),  # crosses into February
    Traj(3, 103, (O, D), dates=(20260215, 20260215)),
]


@pytest.mark.parametrize(
    ("from_date_id", "to_date_id", "expected_trajs"),
    [
        (None, None, 3),
        (20260110, None, 3),  # lower bound inclusive
        (20260111, None, 2),
        (None, 20260215, 3),  # upper bound inclusive
        (None, 20260214, 2),
        (20260101, 20260131, 1),  # trajectory 2 reaches D after the range
        (20260201, 20260228, 1),  # trajectory 2 left O before the range
        (20260131, 20260201, 1),
        (20260301, None, 0),
    ],
)
def test_date_range_applies_to_both_visits(from_date_id, to_date_id, expected_trajs):
    db = _create_db(DATE_TRAJS)
    f = Filters(from_date_id=from_date_id, to_date_id=to_date_id)
    assert db.count(O, D, f) == (expected_trajs, expected_trajs)


def test_date_filter_can_select_a_later_revisit():
    # O on day 10, D on day 11, O again on day 20, D again on day 21.
    db = _create_db(
        [Traj(1, 101, (O, D, O, D), dates=(20260110, 20260111, 20260120, 20260121))]
    )
    assert db.count(O, D, Filters(from_date_id=20260115)) == (1, 1)
    assert db.count(O, D, Filters(from_date_id=20260121)) == (0, 0)


# --------------------------------------------------------------------------- #
# Randomised comparison with the Python reference
# --------------------------------------------------------------------------- #


def _random_trajs(rng: random.Random, cells: list[str], n: int) -> list[Traj]:
    trajs = []
    for traj_id in range(1, n + 1):
        length = rng.randint(1, 8)
        visit_cells = [rng.choice(cells)]
        for _ in range(length - 1):  # consecutive visits are to different cells
            visit_cells.append(rng.choice([c for c in cells if c != visit_cells[-1]]))
        start = rng.randint(1, 25)
        dates = tuple(20260100 + min(start + i // 3, 31) for i in range(length))
        # entry times grow along the trajectory, as in the warehouse
        seconds = tuple(sorted(rng.randint(0, 86399) for _ in range(length)))
        trajs.append(
            Traj(
                traj_id=traj_id,
                vessel_id=rng.randint(1, n // 3),
                cells=tuple(visit_cells),
                dates=dates,
                seconds=seconds,
                vessel_type=rng.choice(list(VESSEL_TYPES.values())),
                transponder_type=rng.choice(list(TRANSPONDER_TYPES.values())),
                flag=rng.choice(["DK", "NO", "SE", "DE"]),
                traj_type=rng.choice(["in motion"] * 4 + ["stationary"]),
            )
        )
    return trajs


RANDOM_FILTERS = [
    Filters(),
    Filters(from_date_id=20260108, to_date_id=20260120),
    Filters(vessel_types=["cargo", "tanker"]),
    Filters(transponder_types=["class b"]),
    Filters(flag_nations=["DK", "SE"]),
    Filters(
        from_date_id=20260105,
        vessel_types=["cargo", "fishing"],
        transponder_types=["class a"],
        flag_nations=["DK", "NO", "DE"],
    ),
]


@pytest.mark.parametrize("seed", range(5))
@pytest.mark.parametrize("direction", ["->", "<-", "<->"])
def test_matches_python_reference_on_random_trajectories(seed, direction):
    rng = random.Random(seed)
    cells = [f"quadkey:{d}" for d in ["0", "1", "2", "3"]] + [
        "quadkey:30",
        "quadkey:31",
    ]
    trajs = _random_trajs(rng, cells, n=150)
    db = _create_db(trajs)

    for base in RANDOM_FILTERS:
        f = Filters(**{**base.__dict__, "direction": direction})
        for origin in cells:
            actual = db.counts(origin, cells, f)
            expected = {d: _expected_count(trajs, origin, d, f) for d in cells}
            assert actual == expected, (origin, f)


# --------------------------------------------------------------------------- #
# Quadkey helpers
# --------------------------------------------------------------------------- #


@pytest.fixture(scope="module")
def macros_con() -> duckdb.DuckDBPyConnection:
    return _create_db([]).con


@pytest.mark.parametrize(
    ("cell_id", "tile"),
    [
        ("quadkey:0", (0, 0, 1)),
        ("quadkey:1", (1, 0, 1)),
        ("quadkey:2", (0, 1, 1)),
        ("quadkey:3", (1, 1, 1)),
        ("quadkey:213", (3, 5, 3)),
        (CENTER, (8652, 5231, 14)),
    ],
)
def test_quadkey_to_tile_known_values(macros_con, cell_id, tile):
    row = macros_con.execute(
        "SELECT t.x, t.y, t.z FROM (SELECT ais.main.quadkey_to_tile(?) AS t)", [cell_id]
    ).fetchone()
    assert row == tile


def test_quadkey_round_trips_against_python_encoder(macros_con):
    rng = random.Random(42)
    tiles = [(0, 0, 1)]
    for z in range(1, 24):
        for _ in range(20):
            tiles.append((rng.randrange(1 << z), rng.randrange(1 << z), z))
        tiles.append(((1 << z) - 1, (1 << z) - 1, z))  # far corner
    for x, y, z in tiles:
        expected = _py_tile_to_quadkey(x, y, z)
        encoded, decoded = macros_con.execute(
            """
            SELECT ais.main.tile_to_quadkey(?::BIGINT, ?::BIGINT, ?::INTEGER),
                   ais.main.quadkey_to_tile(?)
            """,
            [x, y, z, expected],
        ).fetchone()
        assert encoded == expected
        assert (decoded["x"], decoded["y"], decoded["z"]) == (x, y, z)


@pytest.mark.parametrize("cell_id", ["h3:8a2a1072b59ffff", "square:1:2", "0123"])
def test_quadkey_to_tile_rejects_other_grids(macros_con, cell_id):
    with pytest.raises(duckdb.Error, match="not a quadkey cell id"):
        macros_con.execute("SELECT ais.main.quadkey_to_tile(?)", [cell_id]).fetchall()


def _python_rings(cell_id: str, rings: int) -> dict[str, int]:
    digits = cell_id.removeprefix("quadkey:")
    z = len(digits)
    x = y = 0
    for d in map(int, digits):
        x, y = (x << 1) | (d & 1), (y << 1) | (d >> 1)
    out = {}
    for dx in range(-rings, rings + 1):
        for dy in range(-rings, rings + 1):
            nx, ny = x + dx, y + dy
            if (dx, dy) != (0, 0) and 0 <= nx < 1 << z and 0 <= ny < 1 << z:
                out[_py_tile_to_quadkey(nx, ny, z)] = max(abs(dx), abs(dy))
    return out


def _sql_rings(con, cell_id: str, rings: int) -> dict[str, int]:
    rows = con.execute(
        "SELECT grid_cell_id, ring FROM ais.main.quadkey_rings(?, ?)", [cell_id, rings]
    ).fetchall()
    cells = dict(rows)
    assert len(cells) == len(rows), "duplicate cells"
    return cells


def test_quadkey_ring_one_is_the_eight_known_neighbours(macros_con):
    assert _sql_rings(macros_con, CENTER, 1) == dict.fromkeys(RING_1, 1)


@pytest.mark.parametrize("rings", [1, 2, 3, 5])
def test_quadkey_ring_sizes(macros_con, rings):
    cells = _sql_rings(macros_con, CENTER, rings)
    for k in range(1, rings + 1):
        assert sum(1 for r in cells.values() if r == k) == 8 * k
    assert CENTER not in cells


@pytest.mark.parametrize(
    ("cell_id", "rings"),
    [
        (CENTER, 4),
        ("quadkey:0", 1),  # top-left corner of the world
        ("quadkey:3", 2),  # bottom-right corner, rings wider than the map
        ("quadkey:000", 2),  # map edge
        ("quadkey:1333", 3),  # top edge
        ("quadkey:12020113203322012", 2),  # deeper level
    ],
)
def test_quadkey_rings_match_python(macros_con, cell_id, rings):
    assert _sql_rings(macros_con, cell_id, rings) == _python_rings(cell_id, rings)


def test_quadkey_rings_are_clipped_at_the_map_edge(macros_con):
    # Level 1 is a 2x2 map: every cell has exactly three neighbours.
    for cell in ["quadkey:0", "quadkey:1", "quadkey:2", "quadkey:3"]:
        assert _sql_rings(macros_con, cell, 3) == {
            c: 1
            for c in ["quadkey:0", "quadkey:1", "quadkey:2", "quadkey:3"]
            if c != cell
        }


# --------------------------------------------------------------------------- #
# Ring OD macro
# --------------------------------------------------------------------------- #


def _ring_db() -> tuple[OdDb, dict[str, int]]:
    ring_cells = _python_rings(CENTER, 2)
    r1 = sorted(c for c, r in ring_cells.items() if r == 1)
    r2 = sorted(c for c, r in ring_cells.items() if r == 2)
    far = _python_rings(CENTER, 3)
    r3 = sorted(c for c, r in far.items() if r == 3)
    trajs = [
        Traj(1, 101, (CENTER, r1[0], r2[0])),
        Traj(2, 102, (CENTER, r1[0])),
        Traj(3, 103, (r1[1], CENTER)),  # inbound only
        Traj(4, 104, (CENTER, r1[2], r2[1], r3[0])),
        Traj(5, 105, (r2[2], r1[3], CENTER, r1[4]), vessel_type="tanker"),
        Traj(6, 106, (CENTER, r1[0]), traj_type="stationary"),
    ]
    return _create_db(trajs), ring_cells


@pytest.mark.parametrize("rings", [1, 2, 3])
@pytest.mark.parametrize("direction", ["->", "<-", "<->"])
def test_rings_match_single_cell_counts(rings, direction):
    db, _ = _ring_db()
    f = Filters(direction=direction)
    rows = db.rings(CENTER, rings, f)

    expected_cells = _python_rings(CENTER, rings)
    assert {r[2]: r[0] for r in rows} == expected_cells
    assert len(rows) == len(expected_cells)
    for ring, origin, dest, no_vessels, no_trajs in rows:
        assert origin == CENTER
        assert (no_vessels, no_trajs) == db.count(CENTER, dest, f)


def test_rings_defaults_to_one_ring():
    db, _ = _ring_db()
    rows = db.rings(CENTER)
    assert {r[0] for r in rows} == {1}
    assert {r[2] for r in rows} == RING_1


def test_rings_passes_filters_through():
    db, _ = _ring_db()
    f = Filters(direction="<->", vessel_types=["tanker"])
    counts = {r[2]: r[3] for r in db.rings(CENTER, 2, f)}
    assert sum(counts.values()) == 3  # trajectory 5 touches three neighbours
    assert all(db.count(CENTER, d, f)[0] == n for d, n in counts.items())


def test_rings_are_ordered_by_ring_then_vessels_then_cell():
    db, _ = _ring_db()
    rows = db.rings(CENTER, 3, Filters(direction="<->"))
    keys = [(r[0], -r[3], r[2]) for r in rows]
    assert keys == sorted(keys)


# --------------------------------------------------------------------------- #
# Corridor macro
# --------------------------------------------------------------------------- #

Y = "quadkey:3"


@pytest.mark.parametrize(
    ("direction", "expected"),
    [
        # trajectories 1 (O, D), 3 (D, O, D) and 7 (O, X, D) pass O -> D
        ("->", {O: (3, 3), D: (3, 3), X: (1, 1)}),
        # trajectories 2 (D, O) and 3 (D, O, D) pass D -> O
        ("<-", {O: (2, 2), D: (2, 2)}),
        ("<->", {O: (4, 4), D: (4, 4), X: (1, 1)}),
    ],
)
def test_corridor_cells_between_origin_and_destination(direction, expected):
    db = _create_db(DIRECTION_TRAJS)
    assert db.corridor(O, D, Filters(direction=direction)) == expected


@pytest.mark.parametrize("direction", ["->", "<-", "<->"])
def test_corridor_ends_carry_the_pair_counts(direction):
    db = _create_db(DIRECTION_TRAJS)
    f = Filters(direction=direction)
    corridor = db.corridor(O, D, f)
    assert corridor[O] == corridor[D] == db.count(O, D, f)


def test_corridor_takes_each_passage_and_skips_detours_in_between():
    # O -> X -> D, then a detour via Y back to O, then O -> D again
    db = _create_db([Traj(1, 101, (O, X, D, Y, O, D))])
    assert db.corridor(O, D) == {O: (1, 1), X: (1, 1), D: (1, 1)}
    # the way back, D -> Y -> O, is the corridor in the other direction
    assert db.corridor(O, D, Filters(direction="<-")) == {
        D: (1, 1),
        Y: (1, 1),
        O: (1, 1),
    }


def test_corridor_counts_vessels_and_trajectories_per_cell():
    db = _create_db(
        [
            Traj(1, 101, (O, X, D)),
            Traj(2, 101, (O, X, D)),  # same vessel, second trip
            Traj(3, 102, (O, Y, D)),
        ]
    )
    assert db.corridor(O, D) == {O: (2, 3), D: (2, 3), X: (1, 2), Y: (1, 1)}


def test_corridor_is_empty_without_a_passage():
    db = _create_db([Traj(1, 101, (D, X, O)), Traj(2, 102, (O, X))])
    assert db.corridor(O, D) == {}
    assert db.corridor(O, "quadkey:31") == {}  # unknown cell


def test_corridor_stays_on_the_trajectory_grid():
    # the same trajectory id on another grid, with its own cell sequence
    db = _create_db(
        [
            Traj(1, 101, (O, X, D)),
            Traj(1, 101, (Y, Y, Y), grid_type_id=2),
        ]
    )
    assert db.corridor(O, D) == {O: (1, 1), X: (1, 1), D: (1, 1)}


def test_corridor_from_a_cell_to_itself_is_the_loops():
    db = _create_db([Traj(1, 101, (O, X, O)), Traj(2, 102, (O, D))])
    assert db.corridor(O, O) == {O: (1, 1), X: (1, 1)}


@pytest.mark.parametrize(
    "filters",
    [
        Filters(vessel_types=["cargo"]),
        Filters(transponder_types=["class b"]),
        Filters(flag_nations=["DK"]),
        Filters(vessel_types=["tanker"], flag_nations=["DK"]),
    ],
)
def test_corridor_filters(filters):
    trajs = [
        Traj(1, 101, (O, X, D), vessel_type="cargo", transponder_type="class a"),
        Traj(2, 102, (O, Y, D), vessel_type="tanker", flag="NO"),
        Traj(3, 103, (O, D), vessel_type="fishing", transponder_type="class b"),
        Traj(4, 104, (O, X, D), traj_type="stationary"),
    ]
    db = _create_db(trajs)
    assert db.corridor(O, D, filters) == _expected_corridor(trajs, O, D, filters)


def test_corridor_invalid_direction_raises():
    db = _create_db(DIRECTION_TRAJS)
    with pytest.raises(duckdb.Error, match="direction must be"):
        db.corridor(O, D, Filters(direction="both"))


@pytest.mark.parametrize("seed", range(5))
@pytest.mark.parametrize("direction", ["->", "<-", "<->"])
def test_corridor_matches_python_reference_on_random_trajectories(seed, direction):
    rng = random.Random(seed)
    cells = [f"quadkey:{d}" for d in ["0", "1", "2", "3"]] + [
        "quadkey:30",
        "quadkey:31",
    ]
    trajs = _random_trajs(rng, cells, n=150)
    db = _create_db(trajs)

    for base in RANDOM_FILTERS:
        f = Filters(**{**base.__dict__, "direction": direction})
        for origin in cells:
            for destination in cells:
                actual = db.corridor(origin, destination, f)
                assert actual == _expected_corridor(trajs, origin, destination, f), (
                    origin,
                    destination,
                    f,
                )
                if actual:
                    pair = db.count(origin, destination, f)
                    assert actual[origin] == actual[destination] == pair


# --------------------------------------------------------------------------- #
# Durations
# --------------------------------------------------------------------------- #


def test_duration_is_the_entry_gap_between_origin_and_destination():
    db = _create_db(
        [
            Traj(1, 101, (O, X, D), seconds=(0, 300, 1000)),
            Traj(2, 102, (O, D), seconds=(100, 400)),
            Traj(3, 103, (O, X, D), seconds=(0, 50, 700)),
            Traj(4, 104, (X, D), seconds=(0, 10)),  # never in the origin
        ]
    )
    assert db.durations(O, [D, X]) == {
        D: (300, 1000, pytest.approx(2000 / 3), 700.0),
        X: (50, 300, 175.0, 175.0),
    }


def test_duration_spans_days():
    db = _create_db(
        [Traj(1, 101, (O, D), dates=(20260131, 20260201), seconds=(86000, 400))]
    )
    assert db.durations(O, [D])[D] == (800, 800, 800.0, 800.0)


def test_duration_takes_each_trajectorys_shortest_passage():
    # O ... D takes 1000 s the first time and 100 s the second
    db = _create_db([Traj(1, 101, (O, D, O, D), seconds=(0, 1000, 2000, 2100))])
    assert db.durations(O, [D])[D] == (100, 100, 100.0, 100.0)
    # D -> O: 1000 s from the first destination entry to the next origin entry
    assert (
        db.durations(O, [D], Filters(direction="<-"))[D] == (1000,) * 2 + (1000.0,) * 2
    )


@pytest.mark.parametrize("direction", ["<-", "<->"])
def test_duration_is_positive_for_incoming_trajectories(direction):
    db = _create_db([Traj(1, 101, (D, X, O), seconds=(0, 300, 900))])
    assert db.durations(O, [D], Filters(direction=direction))[D] == (
        900,
        900,
        900.0,
        900.0,
    )


def test_duration_is_null_without_traffic():
    db = _create_db([Traj(1, 101, (D, O))])
    assert db.durations(O, [D, X]) == {D: NO_DURATIONS, X: NO_DURATIONS}


def test_duration_median_of_an_even_count_is_the_midpoint():
    db = _create_db(
        [
            Traj(i, 100 + i, (O, D), seconds=(0, gap))
            for i, gap in enumerate([60, 120, 300, 900], start=1)
        ]
    )
    assert db.durations(O, [D])[D] == (60, 900, 345.0, 210.0)


def test_rings_carry_the_durations():
    neighbour = min(RING_1)
    db = _create_db([Traj(1, 101, (CENTER, neighbour), seconds=(0, 42))])
    rows = db.con.execute(
        """
        SELECT destination_cell_id, min_duration_seconds, median_duration_seconds
        FROM ais.main.od_vessel_count_rings(?)
        WHERE no_vessels > 0
        """,
        [CENTER],
    ).fetchall()
    assert rows == [(neighbour, 42, 42.0)]


def test_corridor_duration_is_the_time_from_the_origin():
    db = _create_db(
        [
            Traj(1, 101, (O, X, D), seconds=(0, 300, 1000)),
            Traj(2, 102, (O, Y, X, D), seconds=(0, 100, 500, 600)),
        ]
    )
    assert db.corridor_durations(O, D) == {
        O: (0, 0, 0.0, 0.0),
        X: (300, 500, 400.0, 400.0),
        Y: (100, 100, 100.0, 100.0),
        D: (600, 1000, 800.0, 800.0),
    }


def test_corridor_incoming_duration_is_the_time_left_to_the_origin():
    db = _create_db([Traj(1, 101, (D, X, O), seconds=(0, 300, 1000))])
    assert db.corridor_durations(O, D, Filters(direction="<-")) == {
        D: (1000, 1000, 1000.0, 1000.0),
        X: (700, 700, 700.0, 700.0),
        O: (0, 0, 0.0, 0.0),
    }


@pytest.mark.parametrize("seed", range(3))
@pytest.mark.parametrize("direction", ["->", "<-", "<->"])
def test_durations_match_python_reference_on_random_trajectories(seed, direction):
    rng = random.Random(seed)
    cells = [f"quadkey:{d}" for d in ["0", "1", "2", "3"]] + ["quadkey:30"]
    trajs = _random_trajs(rng, cells, n=120)
    db = _create_db(trajs)

    for base in RANDOM_FILTERS:
        f = Filters(**{**base.__dict__, "direction": direction})
        for origin in cells:
            actual = db.durations(origin, cells, f)
            expected = {d: _expected_durations(trajs, origin, d, f) for d in cells}
            assert actual == pytest.approx(expected), (origin, f)
            for destination in cells:
                if destination == origin:
                    continue  # the corridor's one row is then the origin's
                corridor = db.corridor_durations(origin, destination, f)
                assert corridor == pytest.approx(
                    _expected_corridor_durations(trajs, origin, destination, f)
                ), (origin, destination, f)
                if corridor:
                    assert corridor[destination] == pytest.approx(actual[destination])
