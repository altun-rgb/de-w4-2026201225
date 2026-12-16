"""Transform: bronze JSON -> silver Parquet (typed rows) -> gold Parquet (daily aggregates per sensor).

Usage:  python src/transform.py 2026-11-03
"""
import json
import logging
import sys

import pandas as pd

from extract import BRONZE, ROOT, setup_logging

SILVER = ROOT / "data" / "silver"
GOLD = ROOT / "data" / "gold"
PM25_LIMIT = 35.0  # µg/m³; hours above this are counted

log = logging.getLogger("transform")


def to_silver(day):
    """Read all raw pages of one day, fix the column types, save one Parquet file."""
    pages = sorted((BRONZE / day).glob("page_*.json"))
    if not pages:
        raise FileNotFoundError(f"no bronze files for {day}; run extract first")
    rows = []
    for p in pages:
        rows.extend(json.loads(p.read_text(encoding="utf-8"))["items"])

    df = pd.DataFrame(rows)
    df = df.astype({"sensor": "string", "city": "string", "temp_c": "float64", "pm25": "float64"})
    df["ts"] = pd.to_datetime(df["ts"])
    df["day"] = df["ts"].dt.date
    df = df.drop_duplicates(subset=["sensor", "ts"])   # one reading per sensor and hour

    SILVER.mkdir(parents=True, exist_ok=True)
    out = SILVER / f"{day}.parquet"
    df.to_parquet(out, index=False)                    # overwrite: rerun gives the same file
    log.info("SILVER_DONE date=%s pages=%d rows=%d", day, len(pages), len(df))
    return df


def to_gold(df, day):
    """One row per (sensor, day): mean temperature, max PM2.5, hours with PM2.5 > 35."""
    gold = (
        df.groupby(["sensor", "day"], as_index=False)
          .agg(avg_temp=("temp_c", "mean"),
               max_pm25=("pm25", "max"),
               hours_pm25_over_35=("pm25", lambda s: int((s > PM25_LIMIT).sum())))
    )
    gold["avg_temp"] = gold["avg_temp"].round(2)

    GOLD.mkdir(parents=True, exist_ok=True)
    gold.to_parquet(GOLD / f"{day}.parquet", index=False)
    log.info("GOLD_DONE date=%s rows=%d", day, len(gold))
    return gold


def transform(day):
    return to_gold(to_silver(day), day)


if __name__ == "__main__":
    setup_logging()
    print(transform(sys.argv[1]).to_string(index=False))
