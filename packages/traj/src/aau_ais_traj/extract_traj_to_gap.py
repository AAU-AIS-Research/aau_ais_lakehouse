import logging

from adbc_driver_manager.dbapi import Connection
from pyarrow import Table

from aau_ais_traj import JINJA_ENV

logger = logging.getLogger(__name__)


def extract(con: Connection, date_id: int) -> Table:
    """
    Extracts the trajectories and stops that start on date_id: the input of
    transform_traj_to_gap.
    """
    q = JINJA_ENV.get_template("gap_extract.sql.jinja2").render()
    with con.cursor() as curs:
        logger.info("Extracting trajectories and stops of %s...", date_id)
        tbl = curs.execute(q, parameters=[date_id, date_id]).fetch_arrow_table()
        logger.info("%s trajectories and stops extracted", len(tbl))
        return tbl


def extract_keys(
    con: Connection, keys_table: str, min_date_id: int, max_date_id: int
) -> Table:
    """
    Extracts the trajectories and stops whose ais_traj_id or ais_stop_id is in
    keys_table, among those that start in [min_date_id; max_date_id], in the
    shape of extract.
    """
    q = JINJA_ENV.get_template("gap_extract.sql.jinja2").render(keys=keys_table)
    with con.cursor() as curs:
        return curs.execute(
            q, parameters=[min_date_id, max_date_id]
        ).fetch_arrow_table()
