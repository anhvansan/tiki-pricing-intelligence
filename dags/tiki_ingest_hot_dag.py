"""Airflow DAG for Hot Tiki categories (1815, 1520) running 4 times/day (VN time)."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

HOT_CATEGORIES: tuple[str, ...] = ("1815", "1520")

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=20),
}


def _crawl_hot_category(category_id: str, **_context: Any) -> dict[str, Any]:
    from src.loader.ingest_tasks import task_crawl_category

    return task_crawl_category(category_id=category_id)


def _validate_upload_gcs(category_id: str, **context: Any) -> dict[str, Any]:
    from src.loader.ingest_tasks import task_validate_and_upload_gcs

    ti = context["ti"]
    crawl_info = ti.xcom_pull(task_ids=f"crawl_{category_id}")
    return task_validate_and_upload_gcs(crawl_info=crawl_info)


def _load_bigquery(category_id: str, **context: Any) -> dict[str, Any]:
    from src.loader.ingest_tasks import task_load_bigquery

    ti = context["ti"]
    upload_info = ti.xcom_pull(task_ids=f"validate_upload_gcs_{category_id}")
    return task_load_bigquery(upload_info=upload_info)


with DAG(
    dag_id="tiki_ingest_hot",
    description="Crawl -> Validate/Parquet/GCS -> BigQuery (tiki_raw) for Hot categories",
    schedule="30 8,12,18,22 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["tiki", "ingest", "hot"],
) as dag:
    prev_bq_task: PythonOperator | None = None
    for cat_id in HOT_CATEGORIES:
        crawl_task = PythonOperator(
            task_id=f"crawl_{cat_id}",
            python_callable=_crawl_hot_category,
            op_kwargs={"category_id": cat_id},
        )
        upload_task = PythonOperator(
            task_id=f"validate_upload_gcs_{cat_id}",
            python_callable=_validate_upload_gcs,
            op_kwargs={"category_id": cat_id},
        )
        bq_task = PythonOperator(
            task_id=f"load_bigquery_{cat_id}",
            python_callable=_load_bigquery,
            op_kwargs={"category_id": cat_id},
        )
        crawl_task >> upload_task >> bq_task
        if prev_bq_task is not None:
            prev_bq_task >> bq_task
        prev_bq_task = bq_task
