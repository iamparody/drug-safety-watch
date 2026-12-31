from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task

DEFAULT_ARGS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "owner": "data-engineering",
}

LOOKBACK_DAYS = 14      # mirrors ingestion/fda_client.py LOOKBACK_DAYS
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DBT_DIR = f"{PROJECT_DIR}/drug_safety_watch"


@dag(
    dag_id="faers_transform_dbt",
    schedule=None,          # triggered by faers_ingestion; never runs on its own schedule
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["faers", "transform", "dbt", "silver", "gold"],
    doc_md="""
    ## FAERS Transform + dbt DAG

    Two-task pipeline triggered by `faers_ingestion` on each successful run.

    1. **transform** — reads bronze Parquet from S3, flattens and decodes into
       three silver tables (events, drugs, reactions). Reads the ingestion
       watermark from DuckDB to determine the date window.

    2. **dbt_build** — runs `dbt build` against the silver layer, materializes
       `fct_adverse_events` in DuckDB, and runs all 18 data quality tests.
       Fails loudly if any test fails.
    """,
)
def faers_transform_dbt():

    @task
    def transform() -> None:
        import sys
        sys.path.insert(0, PROJECT_DIR)

        from dotenv import load_dotenv
        load_dotenv(f"{PROJECT_DIR}/.env")

        from ingestion.fda_client import PIPELINE_NAME
        from ingestion.watermark import get_watermark
        from transform.clean import run_transform

        watermark = get_watermark(PIPELINE_NAME)
        if watermark is None:
            raise RuntimeError(
                "No ingestion watermark found — run faers_ingestion first."
            )

        end_date = watermark
        start_date = watermark - timedelta(days=LOOKBACK_DAYS)
        print(f"Transforming {start_date} → {end_date}")
        return run_transform(start_date=start_date, end_date=end_date)

    @task
    def check_quality(stats: dict) -> None:
        import sys
        sys.path.insert(0, PROJECT_DIR)

        from quality.checks import check_rejection_rate
        check_rejection_rate(stats["total"], stats["rejected"])

    @task
    def dbt_build() -> None:
        import os
        import subprocess
        import sys
        sys.path.insert(0, PROJECT_DIR)

        from dotenv import load_dotenv
        load_dotenv(f"{PROJECT_DIR}/.env")

        env = {**os.environ}

        result = subprocess.run(  # noqa: PLW1510
            ["dbt", "build"],
            cwd=DBT_DIR,
            env=env,
            capture_output=True,
            text=True,
        )

        print(result.stdout)
        if result.returncode != 0:
            raise RuntimeError(f"dbt build failed:\n{result.stderr}")

    transform_stats = transform()
    transform_stats >> check_quality(transform_stats) >> dbt_build()


faers_transform_dbt()
