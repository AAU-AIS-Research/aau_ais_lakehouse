import logging
from datetime import date, datetime
from functools import cached_property

import duckdb
from aau_ais_core.duckdb_macros import create_temporal_id_to_timestamp
from adbc_driver_manager.dbapi import Connection
from pyarrow import Table

from aau_ais_traj import JINJA_ENV

logger = logging.getLogger(__name__)

FIRST_TRACK_ORDER = "start_date_id ASC, start_time_id ASC"
LAST_TRACK_ORDER = "end_date_id DESC, end_time_id DESC"
STAGING_COLUMNS = [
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


def _date_id_to_date(date_id: int) -> date:
    return datetime.strptime(str(date_id), "%Y%m%d").date()


class StagingTable:
    """
    The first and the last track (trajectory or stop) of every vessel in the
    days that cross-day gaps have been created for. A day is extracted by the
    start_date_id of its tracks, so the loaded range is a range of start dates.
    """

    def __init__(
        self,
        con: Connection,
        db_name: str = "lakehouse",
        schema_name: str = "staging",
        table_name: str = "cross_day_gap",
    ):
        self.__con = con
        self.db = db_name
        self.schema = schema_name
        self.table = table_name

    @property
    def qualified_table_name(self):
        return f'"{self.db}"."{self.schema}"."{self.table}"'

    @cached_property
    def min_date_id(self) -> int | None:
        with self.__con.cursor() as curs:
            q = f"select min(start_date_id) from {self.qualified_table_name};"
            row = curs.execute(q).fetchall()[0]
            return row[0]

    @cached_property
    def min_date(self) -> date | None:
        if not self.min_date_id:
            return
        return _date_id_to_date(self.min_date_id)

    @cached_property
    def min_datetime(self) -> datetime | None:
        with self.__con.cursor() as curs:
            q = f"select min(stot(start_date_id, start_time_id)) from {self.qualified_table_name};"
            row = curs.execute(q).fetchall()[0]
            return row[0]

    @cached_property
    def max_date_id(self) -> int | None:
        with self.__con.cursor() as curs:
            q = f"select max(start_date_id) from {self.qualified_table_name};"
            row = curs.execute(q).fetchall()[0]
            return row[0]

    @cached_property
    def max_date(self) -> date | None:
        if not self.max_date_id:
            return
        return _date_id_to_date(self.max_date_id)

    @cached_property
    def max_datetime(self) -> datetime | None:
        with self.__con.cursor() as curs:
            q = f"select max(stot(end_date_id, end_time_id)) from {self.qualified_table_name};"
            row = curs.execute(q).fetchall()[0]
            return row[0]

    @cached_property
    def is_empty(self) -> bool:
        with self.__con.cursor() as curs:
            q = f"select count(*) from {self.qualified_table_name};"
            row = curs.execute(q).fetchall()[0]
            return row[0] == 0

    def validate_data(self, data: Table) -> None:
        self.validate(*self.__get_date_extent(data))

    def validate(self, min_src_date: date, max_src_date: date) -> None:
        """
        Raises unless the source days are the day before or the day after the
        loaded range.
        """
        if not self.min_date or not self.max_date:
            return

        max_offset = max(
            self.min_date - min_src_date,
            max_src_date - self.max_date,
        )
        if max_offset.days != 1:
            raise ValueError(
                f"No consecutive dates found: {min_src_date}<-{self.min_date} ... {self.max_date}->{max_src_date}"
            )

    def validate_date_id(self, date_id: int):
        """
        Raises unless the day is the day before or the day after the loaded
        range.
        """
        if not self.min_date or not self.max_date:
            return
        date_obj = _date_id_to_date(date_id)

        if date_obj < self.min_date:
            offset = self.min_date - date_obj
            if offset.days != 1:
                raise ValueError(f"{date_obj} is not consecutive to {self.min_date}")
        elif date_obj > self.max_date:
            offset = date_obj - self.max_date
            if offset.days != 1:
                raise ValueError(f"{date_obj} is not consecutive to {self.max_date}")
        else:
            raise ValueError(
                f"{date_obj} is already loaded, loaded interval: [{self.min_date}; {self.max_date}]"
            )

    def validate_keys(self) -> None:
        """
        Raises if a track in the staging table has no vessel_id or no track
        key: rows staged before the keys were added. Rebuild the table.
        """
        q = f"""
select count(*)
from {self.qualified_table_name}
where vessel_id is null
    or (ais_traj_id is null) = (ais_stop_id is null);
"""
        with self.__con.cursor() as curs:
            missing = curs.execute(q).fetchall()[0][0]
        if missing:
            raise ValueError(
                f"{missing} tracks in {self.qualified_table_name} have no vessel_id or no "
                "single track key: rebuild the staging table"
            )

    def merge_into(self, data: Table) -> Table:
        """
        Merges the consecutive side of the staging table into the data source
        and returns it: the first track of each vessel when the data source is
        the day before the loaded range, the last track when it is the day after.
        """
        if not self.min_datetime or not self.max_datetime:
            return data

        self.validate_data(data)
        min_src_datetime, max_src_datetime = self.__get_temporal_extent(data)

        self.validate_keys()
        if min_src_datetime < self.min_datetime:
            order = FIRST_TRACK_ORDER
        elif max_src_datetime > self.max_datetime:
            order = LAST_TRACK_ORDER
        else:
            raise ValueError("Data source has already been processed")

        q = f"""
SELECT *
FROM {self.qualified_table_name}
QUALIFY
    row_number() OVER (
        PARTITION BY vessel_id
        ORDER BY {order}
    ) = 1
"""
        with self.__con.cursor() as curs:
            staging = curs.execute(q).fetch_arrow_table()  # noqa: F841
            return duckdb.query(
                """
SELECT * FROM staging
UNION BY NAME
SELECT * FROM data;
"""
            ).to_arrow_table()

    def expand(self, data: Table):
        """
        Expands the staging table with a data source that is the day before or
        the day after the loaded range. Does not commit.
        """
        self.validate_data(data)

        columns = ", ".join(STAGING_COLUMNS)
        with self.__con.cursor() as curs:
            q = f"SELECT * FROM {self.qualified_table_name};"
            old_staging_table = curs.execute(q).fetch_arrow_table()  # noqa: F841
            q = f"""
WITH all_data AS (
    SELECT * FROM old_staging_table
    UNION BY NAME
    SELECT {columns} FROM data
)
SELECT *
FROM all_data
QUALIFY
    row_number() OVER (PARTITION BY vessel_id ORDER BY {FIRST_TRACK_ORDER}) = 1
    OR
    row_number() OVER (PARTITION BY vessel_id ORDER BY {LAST_TRACK_ORDER}) = 1;
"""
            new_staging_table = duckdb.query(q).to_arrow_table()
            self.__replace_content(curs, new_staging_table)

    def rebuild(self, min_date_id: int, max_date_id: int) -> None:
        """
        Replaces the content of the staging table with the first and the last
        track of every vessel in the days [min_date_id; max_date_id], read from
        the trajectory and stop fact tables. The range must be the days that
        gaps have been created for. Does not commit.
        """
        min_date_id, max_date_id = int(min_date_id), int(max_date_id)
        if min_date_id > max_date_id:
            raise ValueError(f"Empty range: [{min_date_id}; {max_date_id}]")

        q = JINJA_ENV.get_template("gap_staging_rebuild.sql.jinja2").render(
            staging_table=self.qualified_table_name,
            first_track_order=FIRST_TRACK_ORDER,
            last_track_order=LAST_TRACK_ORDER,
        )
        with self.__con.cursor() as curs:
            logger.info(
                "Rebuilding %s from [%s; %s]...",
                self.qualified_table_name,
                min_date_id,
                max_date_id,
            )
            curs.execute(f"DELETE FROM {self.qualified_table_name};").fetchall()
            curs.execute(q, parameters=[min_date_id, max_date_id]).fetchall()

    def __replace_content(self, curs, tbl: Table) -> None:
        temp_table = f"{self.table}_new"
        curs.adbc_ingest(temp_table, tbl, mode="replace", temporary=True)
        curs.execute(f"DELETE FROM {self.qualified_table_name};").fetchall()
        curs.execute(
            f"INSERT INTO {self.qualified_table_name} BY NAME SELECT * FROM {temp_table};"
        ).fetchall()

    def __get_date_extent(self, data: Table) -> tuple[date, date]:
        q = "select min(start_date_id), max(start_date_id) from data;"
        min_date_id, max_date_id = duckdb.query(q).fetchall()[0]
        return _date_id_to_date(min_date_id), _date_id_to_date(max_date_id)

    def __get_temporal_extent(self, data: Table) -> tuple[datetime, datetime]:
        q = """
select
    min(temporal_id_to_timestamp(start_date_id, start_time_id)),
    max(temporal_id_to_timestamp(end_date_id, end_time_id))
from data;
"""
        with duckdb.connect() as con:
            create_temporal_id_to_timestamp(con)
            return con.query(q).fetchall()[0]
