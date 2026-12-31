from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

DEFAULT_ARGS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "owner": "data-engineering",
}


@dag(
    dag_id="faers_ingestion",
    schedule=None,          # manual for dev; set "0 6 1 1,4,7,10 *" for quarterly
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["faers", "ingestion", "bronze"],
    doc_md="""
    ## FAERS Ingestion DAG

    Fetches FDA adverse event reports from the OpenFDA API and writes raw
    Parquet files to S3 bronze layer. Watermark-aware — resumes from last
    processed date on each run.

    **On success:** triggers `faers_transform_dbt` automatically.

    **SLA:** alerts if ingestion exceeds 2 hours.
    """,
)
def faers_ingestion():

    @task(sla=timedelta(hours=2))
    def ingest() -> None:
        import sys
        sys.path.insert(0, PROJECT_DIR)

        from dotenv import load_dotenv
        load_dotenv(f"{PROJECT_DIR}/.env")

        from ingestion.fda_client import PIPELINE_NAME, run_incremental
        from ingestion.watermark import get_watermark

        watermark_before = get_watermark(PIPELINE_NAME)
        print(f"Watermark before ingestion: {watermark_before}")

        run_incremental()

        watermark_after = get_watermark(PIPELINE_NAME)
        print(f"Watermark after ingestion:  {watermark_after}")

    @task
    def check_volume() -> None:
        import sys
        sys.path.insert(0, PROJECT_DIR)

        from dotenv import load_dotenv
        load_dotenv(f"{PROJECT_DIR}/.env")

        from ingestion.fda_client import PIPELINE_NAME
        from ingestion.watermark import get_records_fetched
        from quality.checks import check_volume as _check

        _check(get_records_fetched(PIPELINE_NAME))

    trigger_transform_dbt = TriggerDagRunOperator(
        task_id="trigger_transform_dbt",
        trigger_dag_id="faers_transform_dbt",
        wait_for_completion=False,
    )

    ingest() >> check_volume() >> trigger_transform_dbt


faers_ingestion()
