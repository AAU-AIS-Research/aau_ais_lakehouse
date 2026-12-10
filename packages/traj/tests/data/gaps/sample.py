"""
Samples the tracks and the gaps in this folder from the lakehouse (read-only).

    HARDCHARGER__HOST=... HARDCHARGER__USER=... HARDCHARGER__PASSWORD=... \
        uv run python tests/data/gaps/sample.py tests/data/gaps

Optional: HARDCHARGER__PORT (3306), HARDCHARGER__USE_TLS (false).
"""

import hashlib
import os
import sys
from pathlib import Path

import duckdb
from aau_ais_core.settings import HardchargerConnectionSettings
from pydantic import SecretStr

OUT = Path(sys.argv[1])
MIN_DATE_ID, MAX_DATE_ID = 20260310, 20260313
# fmt: off
VESSEL_IDS = [
    29825, 30139, 30920, 32130, 33386, 58298,  # busy
    41366, 55928, 34416, 67874,  # absent on the middle days
    71308, 37875, 70505,  # a single track
    32560, 31071, 27710,  # imo is null
    47958, 54097, 31275, 35930, 30588, 55785,  # one mmsi, null and set imo
    34104, 57394,  # first day only
    70135, 71844,  # last day only
    28924,  # tracks that start just after midnight
]
# fmt: on


def settings() -> HardchargerConnectionSettings:
    return HardchargerConnectionSettings(
        host=os.environ["HARDCHARGER__HOST"],
        port=int(os.environ.get("HARDCHARGER__PORT", "3306")),
        user=os.environ["HARDCHARGER__USER"],
        password=SecretStr(os.environ["HARDCHARGER__PASSWORD"]),
        use_tls=os.environ.get("HARDCHARGER__USE_TLS", "false").lower() == "true",
    )


TRACKS = """
WITH traj_data AS (
    SELECT vessel_id, transponder_type_id, vessel_type_id, state_change_id, alpha2,
        start_date_id, end_date_id, start_time_id, end_time_id, 'in motion' AS type,
        start_point, end_point
    FROM lakehouse.fact.ais_traj_fact
        INNER JOIN dim.traj_geom_dim USING (geom_id)
    WHERE start_date_id BETWEEN $1 AND $2 AND list_contains($3, vessel_id)
), stop_data AS (
    SELECT vessel_id, transponder_type_id, vessel_type_id, state_change_id, alpha2,
        start_date_id, end_date_id, start_time_id, end_time_id, 'stationary' AS type,
        start_point, end_point
    FROM lakehouse.fact.ais_stop_fact
        INNER JOIN dim.stop_geom_dim USING (geom_id)
    WHERE start_date_id BETWEEN $1 AND $2 AND list_contains($3, vessel_id)
), combined AS (
    SELECT * FROM traj_data UNION BY NAME SELECT * FROM stop_data
)
SELECT
    mmsi, imo, transponder_type, vessel_type, alpha2,
    start_date_id, end_date_id, start_time_id, end_time_id,
    type, state_change,
    ST_AsWKB(start_point) AS start_point,
    ST_AsWKB(end_point) AS end_point
FROM combined
    INNER JOIN dim.vessel_dim               USING (vessel_id)
    INNER JOIN dim.transponder_type_dim     USING (transponder_type_id)
    INNER JOIN dim.vessel_type_dim          USING (vessel_type_id)
    INNER JOIN dim.traj_state_change_dim    USING (state_change_id)
ORDER BY mmsi, imo NULLS FIRST, start_date_id, start_time_id
"""

GAPS = """
SELECT
    mmsi, imo,
    start_date_id, start_time_id, end_date_id, end_time_id,
    short_name AS gap_type,
    state_change,
    seconds, meters, required_avg_speed_kt,
    ST_AsWKB(geom) AS geom
FROM lakehouse.fact.ais_gap_fact
    INNER JOIN dim.vessel_dim            USING (vessel_id)
    INNER JOIN dim.gap_type_dim          USING (gap_type_id)
    INNER JOIN dim.traj_state_change_dim USING (state_change_id)
WHERE start_date_id >= $1 AND end_date_id <= $2 AND list_contains($3, vessel_id)
ORDER BY mmsi, imo NULLS FIRST, start_date_id, start_time_id
"""


def main():
    params = [MIN_DATE_ID, MAX_DATE_ID, VESSEL_IDS]
    with settings().connect(autocommit=True) as con, con.cursor() as curs:
        tracks = curs.execute(TRACKS, parameters=params).fetch_arrow_table()
        gaps = curs.execute(GAPS, parameters=params).fetch_arrow_table()

    OUT.mkdir(parents=True, exist_ok=True)
    sums = []
    for name, tbl in [("gaps", gaps), ("tracks", tracks)]:
        path = OUT / f"{name}.parquet"
        duckdb.from_arrow(tbl).write_parquet(path.as_posix(), compression="zstd")
        sums.append(f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n")
        print(f"{path}: {len(tbl)} rows")
    (OUT / "SHA256SUMS").write_text("".join(sums), newline="\n")


if __name__ == "__main__":
    main()
