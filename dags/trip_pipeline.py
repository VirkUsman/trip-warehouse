"""Daily trip pipeline: land raw files, clean with Spark, check the reject rate, build dbt.

Every task is keyed on the run's logical date ({{ ds }}), so re-running a day or backfilling a
range rewrites only that day's folders. max_active_runs is 1 because the DuckDB file the dbt
step writes to takes a single writer.
"""
from __future__ import annotations

import json
import os
import shlex
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

HOME = os.environ.get("TRIPWH_HOME", "/opt/tripwh")
PY = os.environ.get("TRIPWH_PYTHON", "python")
MAX_REJECT_SHARE = 0.10
# Shell-quoted once, because a checkout under a path with a space broke every bash task.
Q_HOME = shlex.quote(HOME)
Q_PY = shlex.quote(PY)
DBT_VARS = shlex.quote(json.dumps({"clean_path": f"{HOME}/data/clean"}))


def check_reject_rate(ds: str, home: str = HOME, limit: float = MAX_REJECT_SHARE) -> float:
    """Fail the run when more than `limit` of the day's rows were rejected."""
    stats = json.loads((Path(home) / "data" / "stats" / f"{ds}.json").read_text())
    if stats["rows_in"] == 0:
        raise AirflowFailException(f"{ds}: the day has no rows at all")
    share = stats["rows_rejected"] / stats["rows_in"]
    if share > limit:
        raise AirflowFailException(f"{ds}: {share:.1%} of rows rejected, limit is {limit:.0%}")
    return share


default_args = {
    "owner": "data-eng",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=1),
}

with DAG(
    dag_id="trip_pipeline",
    description="ingest -> spark clean -> reject-rate check -> dbt build",
    start_date=datetime(2026, 1, 1),
    schedule="0 3 * * *",
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    dagrun_timeout=timedelta(hours=3),
    tags=["trips", "spark", "dbt"],
) as dag:
    ingest = BashOperator(
        task_id="ingest",
        bash_command=(
            f"cd {Q_HOME} && {Q_PY} -m tripwh.generate --out data/raw "
            "--start {{ ds }} --days 1"
        ),
    )

    spark_clean = BashOperator(
        task_id="spark_clean",
        bash_command=(
            f"cd {Q_HOME} && {Q_PY} -m tripwh.spark_job "
            "--input data/raw/dt={{ ds }} --output data/clean "
            "--rejects data/rejected/dt={{ ds }} --stats data/stats/{{ ds }}.json"
        ),
    )

    reject_rate = PythonOperator(
        task_id="check_reject_rate",
        python_callable=check_reject_rate,
        op_kwargs={"ds": "{{ ds }}"},
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {shlex.quote(HOME + '/dbt')} && dbt build --profiles-dir . "
            f"--vars {DBT_VARS}"
        ),
        sla=timedelta(minutes=45),
    )

    ingest >> spark_clean >> reject_rate >> dbt_build
