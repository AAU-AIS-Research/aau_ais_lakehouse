"""
An in-memory DuckDB database that stands in for the Hardcharger ADBC
connection in the tests.
"""

import duckdb
from aau_ais_core.duckdb_macros import create_temporal_id_to_timestamp


class FakeCursor:
    def __init__(self, con: duckdb.DuckDBPyConnection):
        self.__con = con

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, q: str, parameters=None):
        self.__con.execute(q, parameters)
        return self.__con

    def adbc_ingest(self, table, data, mode, temporary):
        assert mode == "replace" and temporary
        self.__con.register("ingest_data", data)
        self.__con.execute(
            f'CREATE OR REPLACE TEMP TABLE "{table}" AS SELECT * FROM ingest_data'
        )
        self.__con.unregister("ingest_data")


class FakeConnection:
    """The part of an ADBC connection that StagingTable uses."""

    def __init__(self):
        self.duckdb = duckdb.connect()
        self.duckdb.load_extension("spatial")
        self.duckdb.execute("ATTACH ':memory:' AS lakehouse")
        self.duckdb.execute("CREATE SCHEMA lakehouse.staging")
        create_temporal_id_to_timestamp(self.duckdb)
        self.duckdb.execute(
            "CREATE MACRO stot(date_id, time_id) AS temporal_id_to_timestamp(date_id, time_id)"
        )

    def cursor(self):
        return FakeCursor(self.duckdb)
