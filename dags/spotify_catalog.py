"""Airflow 2 DAG for an on-demand catalog refresh."""

from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    "spotify_catalog",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["spotify", "spark"],
) as dag:
    bronze = BashOperator(
        task_id="bronze",
        bash_command=(
            'spark-submit "${SPOTIFY_HOME:?}/jobs/bronze.py" '
            '--source "${SPOTIFY_SOURCE:?}" --lake "${SPOTIFY_LAKE:?}"'
        ),
    )
    silver = BashOperator(
        task_id="silver",
        bash_command='spark-submit "${SPOTIFY_HOME:?}/jobs/silver.py" --lake "${SPOTIFY_LAKE:?}"',
    )
    gold = BashOperator(
        task_id="gold",
        bash_command='spark-submit "${SPOTIFY_HOME:?}/jobs/gold.py" --lake "${SPOTIFY_LAKE:?}"',
    )

    bronze >> silver >> gold
