"""Extract: read every page of one day from the API and save the raw JSON (bronze layer).

Usage:  python src/extract.py 2026-11-03
"""
import json
import logging
import shutil
import sys
from pathlib import Path

import requests

BASE_URL = "http://localhost:8000/v1/readings"
PER_PAGE = 20
TIMEOUT = 10  # seconds; never wait forever for a hanging server

ROOT = Path(__file__).resolve().parent.parent      # project folder (de-w4-<ID>)
LOG_FILE = ROOT / "logs" / "pipeline.log"
BRONZE = ROOT / "data" / "bronze"

log = logging.getLogger("extract")


def setup_logging():
    """Write log lines both to the screen and to logs/pipeline.log (appending)."""
    LOG_FILE.parent.mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8"), logging.StreamHandler()],
    )


def fetch_pages(day):
    """Generator: yields (page_number, response_body) for each page of one day.

    The API has no 'total' or 'next' field, so we stop when a page has
    fewer items than PER_PAGE (the last page) or no items at all.
    """
    page = 1
    while True:
        params = {"date": day, "page": page, "per_page": PER_PAGE}
        resp = requests.get(BASE_URL, params=params, timeout=TIMEOUT)
        log.info("GET date=%s page=%d status=%d", day, page, resp.status_code)
        resp.raise_for_status()          # any error stops the run (retry comes in the next step)

        body = resp.json()
        items = body["items"]
        if not items:
            return
        yield page, body
        if len(items) < PER_PAGE:
            return
        page += 1


def extract(day):
    """Save all pages of `day` to data/bronze/<day>/page_<n>.json.

    Pages are written to a temporary folder first and only moved into place
    when every page succeeded, so a failed run never leaves half a day behind,
    and a rerun replaces the day's files instead of mixing old and new ones.
    """
    final_dir = BRONZE / day
    tmp_dir = BRONZE / f"{day}.tmp"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    tmp_dir.mkdir(parents=True)

    pages = rows = 0
    for page, body in fetch_pages(day):
        (tmp_dir / f"page_{page}.json").write_text(json.dumps(body, ensure_ascii=False), encoding="utf-8")
        pages += 1
        rows += len(body["items"])

    if final_dir.exists():
        shutil.rmtree(final_dir)
    tmp_dir.rename(final_dir)
    log.info("EXTRACT_DONE date=%s pages=%d rows=%d", day, pages, rows)
    return final_dir


if __name__ == "__main__":
    setup_logging()
    extract(sys.argv[1])
