"""End-to-end pipeline DAG: produce -> clean -> dbt build -> quality checks."""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_ROOT = os.environ.get("DE_PROJECT_ROOT", "/opt/pipeline")

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False,
}

with DAG(
    dag_id="clickstream_pipeline",
    description="Synthetic clickstream: ingest, clean, model, validate",
    start_date=datetime(2024, 1, 1),
    schedule="0 2 * * *",          # daily at 02:00
    catchup=False,
    default_args=default_args,
    tags=["data-engineering", "clickstream"],
) as dag:

    ingest = BashOperator(
        task_id="ingest_events",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            "python ingestion/producer.py --days 1 --events-per-day 200000"
        ),
    )

    clean = BashOperator(
        task_id="clean_with_spark",
        bash_command=f"cd {PROJECT_ROOT} && python spark_jobs/transform.py",
    )

    model = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT_ROOT}/dbt_project && dbt run --profiles-dir . && dbt test --profiles-dir .",
    )

    validate = BashOperator(
        task_id="quality_checks",
        bash_command=f"cd {PROJECT_ROOT} && python quality/checks.py",
    )

    ingest >> clean >> model >> validate
