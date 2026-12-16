"""Load: upsert the gold rows of one day into DuckDB, keyed on (sensor, day).

Usage:  python src/load.py 2026-11-03
"""
import logging
import sys

import duckdb

from extract import ROOT, setup_logging
from transform import GOLD

DB_FILE = ROOT / "data" / "warehouse.duckdb"

log = logging.getLogger("load")

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS gold (
    sensor              VARCHAR NOT NULL,
    day                 DATE    NOT NULL,
    avg_temp            DOUBLE,
    max_pm25            DOUBLE,
    hours_pm25_over_35  INTEGER,
    PRIMARY KEY (sensor, day)
)
"""

# Insert new (sensor, day) rows; if the key already exists, update it instead of adding a duplicate.
UPSERT_SQL = """
INSERT INTO gold
SELECT sensor, CAST(day AS DATE), avg_temp, max_pm25, hours_pm25_over_35
FROM read_parquet(?)
ON CONFLICT (sensor, day) DO UPDATE SET
    avg_temp           = excluded.avg_temp,
    max_pm25           = excluded.max_pm25,
    hours_pm25_over_35 = excluded.hours_pm25_over_35
"""


def load(day):
    src = GOLD / f"{day}.parquet"
    if not src.exists():
        raise FileNotFoundError(f"no gold file for {day}; run transform first")
    DB_FILE.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(DB_FILE)) as con:
        con.execute(CREATE_SQL)
        con.execute(UPSERT_SQL, [str(src)])
        day_rows = con.execute("SELECT COUNT(*) FROM gold WHERE day = ?", [day]).fetchone()[0]
        total = con.execute("SELECT COUNT(*) FROM gold").fetchone()[0]
    log.info("LOAD_DONE date=%s day_rows=%d total_rows=%d", day, day_rows, total)
    return total


if __name__ == "__main__":
    setup_logging()
    load(sys.argv[1])
