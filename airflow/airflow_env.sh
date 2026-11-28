#!/usr/bin/env bash

export COMMERCEPULSE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

export AIRFLOW_HOME="$HOME/commercepulse-airflow"

export AIRFLOW__CORE__DAGS_FOLDER="$COMMERCEPULSE_ROOT/airflow/dags"

export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=LocalExecutor

export AIRFLOW__CORE__PARALLELISM=1
export AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1
export AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG=1

export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"

export AIRFLOW__CORE__DEFAULT_TIMEZONE=utc

export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1

export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__PORT=8080
export AIRFLOW__API__WORKERS=1

export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS="admin:admin"

export COMMERCEPULSE_PYTHON="$HOME/commercepulse-venv/bin/python"

mkdir -p "$AIRFLOW_HOME"

