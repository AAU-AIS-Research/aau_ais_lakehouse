import logging

import duckdb
import pyarrow as pa
from aau_ais_schema import IngestionContext
from aau_ais_schema.dim import (
    DateDim,
    DateIdExpander,
    GapTypeDim,
    TimeDim,
    TimeIdExpander,
    TrajStateChangeDim,
    TransponderTypeDim,
    VesselTypeDim,
)
from adbc_driver_manager.dbapi import Connection
from pyarrow import Table

from aau_ais_traj import JINJA_ENV

logger = logging.getLogger(__name__)


def __validate_keys(tbl: Table) -> None:
    q = """
select count(*)
from tbl
where vessel_id is null
    or (start_traj_id is null) = (start_stop_id is null)
    or (end_traj_id is null) = (end_stop_id is null);
"""
    invalid = duckdb.query(q).fetchall()[0][0]
    if invalid:
        raise ValueError(
            f"{invalid} gaps have no vessel_id, or not exactly one start and one end track key"
        )


def delete_replaced(
    dst_con: Connection,
    bounds_table: str,
    load_id: int,
    min_date_id: int,
    max_date_id: int,
) -> int:
    """
    Deletes the gaps that the load load_id replaces: per vessel in bounds_table,
    the gaps not written by load_id that end at a track that starts after
    lower_key and up to and including upper_key (date_id * 1_000_000 + time_id).
    All of them end in [min_date_id; max_date_id]. Does not commit.
    """
    q = f"""
DELETE FROM lakehouse.fact.ais_gap_fact AS g
USING {bounds_table} AS b
WHERE g.vessel_id = b.vessel_id
    AND g.load_id <> $1
    AND g.end_date_id BETWEEN $2 AND $3
    AND g.end_date_id::BIGINT * 1000000 + g.end_time_id > b.lower_key
    AND g.end_date_id::BIGINT * 1000000 + g.end_time_id <= b.upper_key;
"""
    with dst_con.cursor() as curs:
        rows = curs.execute(
            q, parameters=[load_id, min_date_id, max_date_id]
        ).fetchall()
        deleted = rows[0][0] if rows else 0
        logger.info("%s replaced gaps deleted", deleted)
        return deleted


def __get_max_fact_id(dst_con: Connection) -> int:
    with dst_con.cursor() as curs:
        return (
            curs.execute(
                "select max(ais_gap_id) from lakehouse.fact.ais_gap_fact;"
            ).fetchall()[0][0]
            or 0
        )


def __append_src(dst_con: Connection, tbl: Table, load_id: int) -> Table:
    max_fact_id = __get_max_fact_id(dst_con)
    gap_id = pa.array(
        range(max_fact_id + 1, max_fact_id + len(tbl) + 1), type=pa.uint64()
    )
    tbl.append_column("ais_gap_id", gap_id)
    select_stmt = f"""
{max_fact_id} + row_number() over ()    as ais_gap_id,
{load_id}                               as load_id,
*
"""
    return duckdb.from_arrow(tbl).select(select_stmt).to_arrow_table()


def __gap_type_preprocessor(src: Table, name_map: dict[str, str]) -> Table:
    src_len = len(src)
    return src.append_column(
        name_map["long_name"], pa.nulls(src_len, type=pa.string())
    ).append_column(name_map["dsc"], pa.nulls(src_len, type=pa.string()))


def __load_fact(dst_con: Connection, src: Table, load_id: int) -> None:
    with (
        dst_con.cursor() as curs,
        duckdb.connect() as src_con,
        src_con.begin(),
    ):
        src_con.install_extension("spatial")
        src_con.load_extension("spatial")

        temp = JINJA_ENV.get_template("ais_gap_fact_load.sql.jinja2")
        q = temp.render(src_tbl="src")
        data = src_con.query(q).to_arrow_reader()

        curs.adbc_ingest(
            "ais_gap_fact",
            data,
            catalog_name="lakehouse",
            db_schema_name="fact",
            mode="append",
        )


def load(ctx: IngestionContext, tbl: Table):
    __validate_keys(tbl)
    start_tbl_length = len(tbl)
    tbl = __append_src(ctx.connection, tbl, ctx.id)

    ctx.ingest_started()

    # Date Dimension
    date_dim = DateDim(ctx.connection, pre_processors=[DateIdExpander()])
    date_dim.load(tbl, name_map={"date_id": "start_date_id"})
    date_dim.load(tbl, name_map={"date_id": "end_date_id"})

    # Time Dimension
    time_dim = TimeDim(ctx.connection, pre_processors=[TimeIdExpander()])
    time_dim.load(tbl, name_map={"time_id": "start_time_id"})
    time_dim.load(tbl, name_map={"time_id": "end_time_id"})

    tbl = TransponderTypeDim(ctx.connection).load(tbl)
    tbl = VesselTypeDim(ctx.connection).load(tbl)
    tbl = TrajStateChangeDim(ctx.connection).load(tbl)  # what if midnight
    tbl = GapTypeDim(ctx.connection, pre_processors=[__gap_type_preprocessor]).load(
        tbl, name_map={"short_name": "gap_type"}
    )

    # Set the default "empty" gap_imp_id in the source data
    gap_imp_id = ctx.connection.execute(
        "select gap_imp_id from ais.dim.gap_imp_mv_dim where method_name = 'empty'"
    ).fetchall()[0][0]
    tbl = tbl.append_column(
        "gap_imp_id", pa.array([gap_imp_id] * len(tbl), type=pa.int32())
    )

    assert len(tbl) - start_tbl_length == 0, (
        f"Source length: {start_tbl_length} is not equal to table length after processing: {len(tbl)}"
    )
    logger.info("Committing dimension table ingest")
    ctx.connection.commit()
    logger.info("Dimension ingestion committed")

    __load_fact(ctx.connection, tbl, ctx.id)
    ctx.ingest_stopped()
