"""A manually triggered check of the local Airflow scheduler and executor."""

from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="hello_minibank",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
):
    BashOperator(task_id="hello", bash_command='echo "Hello MiniBank"')
