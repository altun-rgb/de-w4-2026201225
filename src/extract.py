"""Extract: read every page of one day from the unreliable API and save the raw JSON (bronze layer).

Usage:  python src/extract.py 2026-11-03
Retry settings can be changed without editing code, e.g.:
        MAX_RETRIES=1 python src/extract.py 2026-11-03
"""
import json
import logging
import os
import random
import shutil
import sys
import time
from pathlib import Path

import requests

BASE_URL = "http://localhost:8000/v1/readings"
PER_PAGE = 20
TIMEOUT = 10  # seconds; never wait forever for a hanging server

# --- retry settings (the teacher may ask to change these in the defense) ---
MAX_RETRIES = int(os.getenv("MAX_RETRIES", 5))      # extra attempts per page after the first one
BASE_DELAY = float(os.getenv("BASE_DELAY", 0.5))    # seconds; doubles on every attempt
MAX_DELAY = float(os.getenv("MAX_DELAY", 30))       # cap so the wait never grows without limit
JITTER = float(os.getenv("JITTER", 0.5))            # random extra seconds, spreads clients apart
RETRY_STATUS = {429, 503}                           # temporary errors worth retrying

ROOT = Path(__file__).resolve().parent.parent      # project folder (de-w4-<ID>)
LOG_FILE = ROOT / "logs" / "pipeline.log"
BRONZE = ROOT / "data" / "bronze"

log = logging.getLogger("extract")


def setup_logging():
    """Write log lines to logs/pipeline.log (appending), and to the screen when run by hand.

    Handlers are added only once, so this is safe to call from every script and from
    Airflow tasks (Airflow already shows our log lines in its own task log).
    """
    LOG_FILE.parent.mkdir(exist_ok=True)
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    if not root.handlers:                                  # plain `python src/...` run
        screen = logging.StreamHandler()
        screen.setFormatter(fmt)
        root.addHandler(screen)
    if not any(getattr(h, "baseFilename", None) == str(LOG_FILE) for h in root.handlers):
        fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
        fh.setFormatter(fmt)
        root.addHandler(fh)


def backoff_wait(attempt, retry_after=None):
    """Seconds to wait before the next attempt.

    Exponential backoff: BASE_DELAY * 2**attempt (0.5, 1, 2, 4, ...), capped at MAX_DELAY,
    plus random jitter so many clients do not all come back at the same moment.
    If the server sent Retry-After, we wait at least that long.
    """
    wait = min(MAX_DELAY, BASE_DELAY * 2 ** attempt) + random.uniform(0, JITTER)
    if retry_after is not None:
        wait = max(wait, retry_after)
    return wait


def get_page(day, page):
    """GET one page with retries. Returns the parsed JSON body or raises after MAX_RETRIES."""
    params = {"date": day, "page": page, "per_page": PER_PAGE}
    for attempt in range(MAX_RETRIES + 1):
        retry_after = None
        try:
            resp = requests.get(BASE_URL, params=params, timeout=TIMEOUT)
        except (requests.Timeout, requests.ConnectionError) as e:
            log.warning("GET date=%s page=%d attempt=%d status=ERR error=%s", day, page, attempt + 1, type(e).__name__)
            status = "ERR"
        else:
            status = resp.status_code
            log.info("GET date=%s page=%d attempt=%d status=%d", day, page, attempt + 1, status)
            if status == 200:
                return resp.json()
            if status not in RETRY_STATUS:
                resp.raise_for_status()          # e.g. 404: retrying will not help, stop now
            if "Retry-After" in resp.headers:
                retry_after = float(resp.headers["Retry-After"])

        if attempt == MAX_RETRIES:
            break
        wait = backoff_wait(attempt, retry_after)
        log.warning("RETRY date=%s page=%d status=%s attempt=%d/%d wait=%.2fs",
                    day, page, status, attempt + 1, MAX_RETRIES, wait)
        time.sleep(wait)

    log.error("GIVE_UP date=%s page=%d after %d attempts", day, page, MAX_RETRIES + 1)
    raise RuntimeError(f"page {page} of {day} failed after {MAX_RETRIES + 1} attempts")


def fetch_pages(day):
    """Generator: yields (page_number, response_body) for each page of one day.

    The API has no 'total' or 'next' field, so we stop when a page has
    fewer items than PER_PAGE (the last page) or no items at all.
    """
    page = 1
    while True:
        body = get_page(day, page)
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
    log.info("START extract date=%s MAX_RETRIES=%d BASE_DELAY=%.2f JITTER=%.2f",
             sys.argv[1], MAX_RETRIES, BASE_DELAY, JITTER)
    extract(sys.argv[1])
