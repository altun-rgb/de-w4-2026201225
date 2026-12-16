"""Run the whole pipeline for one day: extract -> transform -> load.

Usage:  python src/pipeline.py 2026-11-03
"""
import logging
import sys

from extract import extract, setup_logging
from load import load
from transform import transform

log = logging.getLogger("pipeline")


def run(day):
    log.info("PIPELINE_START date=%s", day)
    extract(day)
    transform(day)
    total = load(day)
    log.info("PIPELINE_DONE date=%s total_rows=%d", day, total)


if __name__ == "__main__":
    setup_logging()
    run(sys.argv[1])
