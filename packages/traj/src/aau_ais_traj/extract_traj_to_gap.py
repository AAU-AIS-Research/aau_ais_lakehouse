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
