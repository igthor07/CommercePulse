import os
from pathlib import Path
from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

ROOT = Path(__file__).resolve().parents[2]
PYTHON = Path.home() / "commercepulse-venv/bin/python"


def check_dataset():
    paths = [
        ROOT / "datasets/raw/events_50M.parquet",
        ROOT / "datasets/raw/FreeEcommerceTwin14M"
    ]

    for path in paths:
        if not path.exists():
            raise FileNotFoundError(path)
        print(f"PASS: {path}")


with DAG(
    dag_id="commercepulse_smoke_test",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["commercepulse", "phase7"]
) as dag:

    start = EmptyOperator(task_id="start")

    environment = BashOperator(
        task_id="check_environment",
        bash_command=f'''
        set -e
        cd "{ROOT}"
        "{PYTHON}" --version
        echo "Environment check passed"
        '''
    )

    dataset = PythonOperator(
        task_id="check_dataset",
        python_callable=check_dataset
    )

    end = EmptyOperator(task_id="end")

    start >> environment >> dataset >> end
