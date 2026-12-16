"""Airflow DAG week4_2026201225: extract -> transform -> load for one day ({{ ds }}).

Backfill 1-7 November 2026:
    airflow backfill create --dag-id week4_2026201225 --from-date 2026-11-01 --to-date 2026-11-07
Test one day without the UI:
    airflow dags test week4_2026201225 2026-11-03
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task

# make src/ importable (dags/ and src/ are next to each other in the repo)
SRC = Path(__file__).resolve().parent.parent / "src"
sys.path.insert(0, str(SRC))

default_args = {
    "retries": 2,                          # Airflow retries the whole task if it still fails
    "retry_delay": timedelta(seconds=30),
}


@dag(
    dag_id="week4_2026201225",
    start_date=datetime(2026, 11, 1),
    end_date=datetime(2026, 11, 7),       # the task period; no runs are created after it
    schedule="@daily",
    catchup=False,                         # days only run when we backfill them on purpose
    max_active_runs=1,                     # one day at a time: DuckDB allows one writer
    default_args=default_args,
    tags=["week4", "2026201225"],
)
def week4_2026201225():

    @task
    def extract_task(ds=None):             # ds = logical date of the run, "YYYY-MM-DD"
        from extract import extract, setup_logging
        setup_logging()
        extract(ds)

    @task
    def transform_task(ds=None):
        from extract import setup_logging
        from transform import transform
        setup_logging()
        transform(ds)

    @task
    def load_task(ds=None):
        from extract import setup_logging
        from load import load
        setup_logging()
        load(ds)

    extract_task() >> transform_task() >> load_task()


week4_2026201225()
