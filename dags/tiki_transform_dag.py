"""Airflow DAG for daily dbt transformation and anti-spam Discord Webhook alerting."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DBT_BIN = "/opt/dbt_venv/bin/dbt"
DBT_FLAGS = "--project-dir /opt/airflow/dbt_tiki --profiles-dir /opt/airflow/dbt_tiki"

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}


def _send_discord_alerts(**_context: Any) -> dict[str, int]:
    from src.alerting.discord import run_alerts

    return run_alerts()


with DAG(
    dag_id="tiki_transform_daily",
    description="Run dbt freshness -> dbt snapshot -> dbt build -> Discord alerts",
    schedule="15 9 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["tiki", "transform", "dbt", "alerting"],
) as dag:
    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"{DBT_BIN} source freshness {DBT_FLAGS}",
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"{DBT_BIN} snapshot {DBT_FLAGS}",
    )

    dbt_build_mvp = BashOperator(
        task_id="dbt_build_mvp",
        bash_command=f"{DBT_BIN} build --select staging intermediate marts {DBT_FLAGS}",
    )

    send_discord_alerts = PythonOperator(
        task_id="send_discord_alerts",
        python_callable=_send_discord_alerts,
    )

    dbt_source_freshness >> dbt_snapshot >> dbt_build_mvp >> send_discord_alerts
