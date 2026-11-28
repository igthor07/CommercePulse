import os
import json
import shlex
import shutil

from pathlib import Path
from datetime import datetime, timezone, timedelta

from airflow.sdk import DAG

from airflow.providers.standard.operators.empty import (
    EmptyOperator
)
from airflow.providers.standard.operators.bash import (
    BashOperator
)
from airflow.providers.standard.operators.python import (
    PythonOperator
)
from airflow.providers.standard.sensors.python import (
    PythonSensor
)


ROOT = Path(__file__).resolve().parents[2]

PYTHON = Path(os.environ.get(
    "COMMERCEPULSE_PYTHON",
    str(Path.home() / "commercepulse-venv/bin/python")
))

REPORTS = ROOT / "logs/phase7/reports"

RAW = ROOT / "datasets/raw"

REQUIRED_DATA = [
    RAW / "events_50M.parquet"
] + [
    RAW / "FreeEcommerceTwin14M" / f"{name}.parquet"
    for name in [
        "customers",
        "orders",
        "products",
        "order_items",
        "sessions",
        "returns",
        "support_tickets"
    ]
]

TASK_ENV = {
    "PYSPARK_PYTHON": str(PYTHON),
    "PYSPARK_DRIVER_PYTHON": str(PYTHON),

    "PYSPARK_SUBMIT_ARGS":
        "--driver-memory 3g "
        "--conf spark.sql.inMemoryColumnarStorage.batchSize=1000 "
        "pyspark-shell",

    "EXPECTED_BRONZE": "1010000",

    "CP_PHASE4_REPORT":
        str(REPORTS / "Phase_4_Validation.md"),

    "CP_PHASE5_REPORT":
        str(REPORTS / "Phase_5_Validation.md"),

    "CP_PHASE6_REPORT":
        str(REPORTS / "Phase_6_Validation.md")
}


def check_environment():

    if not PYTHON.is_file():
        raise FileNotFoundError(PYTHON)

    for command in ["java", "docker"]:
        if not shutil.which(command):
            raise RuntimeError(f"Missing command: {command}")

    checkpoint = ROOT / "checkpoints/web_events_bronze"

    for name in ["offsets", "commits"]:
        folder = checkpoint / name

        if not folder.is_dir() or not any(folder.iterdir()):
            raise RuntimeError(
                f"Missing checkpoint state: {folder}"
            )

    REPORTS.mkdir(parents=True, exist_ok=True)

    print("ENVIRONMENT VALIDATION PASSED")


def datasets_available():

    missing = [
        str(path) for path in REQUIRED_DATA
        if not path.is_file()
    ]

    if missing:
        print("Waiting for:", missing)
        return False

    print("All eight raw dataset files available")
    return True


def verify_snapshot():

    exports = ROOT / "datasets/hive_exports"

    pending = (exports / "pending_run.txt").read_text().strip()

    pointer = json.loads(
        (exports / "latest_validated.json").read_text()
    )

    if pointer["run"] != pending:
        raise RuntimeError("Latest export is not validated")

    manifest = json.loads(
        (exports / pointer["manifest"]).read_text()
    )

    if manifest["run"] != pending:
        raise RuntimeError("Manifest mismatch")

    if len(manifest["tables"]) != 17:
        raise RuntimeError("Expected 17 Hive tables")

    print("Validated snapshot:", pending)
    print("Hive tables:", len(manifest["tables"]))
    print("COMMERCEPULSE MASTER PIPELINE PASSED")


with DAG(
    dag_id="commercepulse_master_etl",
    description="CommercePulse end-to-end ETL orchestration",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "retries": 0,
        "execution_timeout": timedelta(hours=2)
    },
    tags=["commercepulse", "etl", "phase7"]
) as dag:

    def python_job(task_id, script, *args):

        command = shlex.join([
            str(PYTHON),
            "-u",
            str(ROOT / script),
            *args
        ])

        return BashOperator(
            task_id=task_id,
            bash_command="exec " + command,
            cwd=str(ROOT),
            env=TASK_ENV,
            append_env=True,
            skip_on_exit_code=None,
            do_xcom_push=False
        )


    def shell_job(task_id, command):

        return BashOperator(
            task_id=task_id,
            bash_command=command,
            cwd=str(ROOT),
            env=TASK_ENV,
            append_env=True,
            skip_on_exit_code=None,
            do_xcom_push=False
        )


    start = EmptyOperator(task_id="start")

    environment = PythonOperator(
        task_id="check_environment",
        python_callable=check_environment
    )

    sensor = PythonSensor(
        task_id="wait_for_datasets",
        python_callable=datasets_available,
        poke_interval=10,
        timeout=120,
        mode="poke"
    )

    kafka_check = python_job(
        "verify_kafka_baseline",
        "airflow/scripts/check_kafka_baseline.py"
    )

    stop_hive = shell_job(
        "stop_hive_for_memory",
        "timeout -k 5s 60s docker stop --time 30 commercepulse-hive"
    )

    bronze = python_job(
        "kafka_to_bronze",
        "spark/streaming/kafka_to_bronze.py"
    )

    bronze_validation = python_job(
        "validate_bronze",
        "scripts/validate_bronze.py",
        "--limit", "1010000",
        "--partition-counts",
        "336440", "336577", "336983"
    )

    web_silver = python_job(
        "web_bronze_to_silver",
        "spark/batch/bronze_to_silver.py"
    )

    web_gold = python_job(
        "web_silver_to_gold",
        "spark/batch/silver_to_gold.py"
    )

    web_validation = python_job(
        "validate_web_pipeline",
        "spark/batch/validate_phase4.py"
    )

    ecommerce_silver = python_job(
        "ecommerce_raw_to_silver",
        "spark/batch/ecommerce_to_silver.py"
    )

    ecommerce_gold = python_job(
        "ecommerce_silver_to_gold",
        "spark/batch/ecommerce_to_gold.py"
    )

    ecommerce_validation = python_job(
        "validate_ecommerce_pipeline",
        "spark/batch/validate_phase5.py"
    )

    hive_export = python_job(
        "export_hive_snapshot",
        "hive/phase6_export.py"
    )

    start_hive = shell_job(
        "start_hive",
        "timeout -k 5s 120s docker compose -f docker/hive-compose.yml up -d --force-recreate --no-deps hive"
    )

    hive_ready = shell_job(
        "wait_for_hive",
        """
        set -e

        for attempt in $(seq 1 12); do

            echo "Hive readiness attempt: $attempt"

            if result=$(timeout -k 5s 90s \
                docker exec commercepulse-hive \
                /opt/hive/bin/beeline \
                -u jdbc:hive2://localhost:10000/default \
                -n hive \
                --silent=true \
                --showHeader=false \
                --outputformat=csv2 \
                -e 'SELECT 1;'); then

                if printf '%s\\n' "$result" | tr -d '\\r' | grep -qx '1'; then
                    echo "HIVE READY"
                    exit 0
                fi

            fi

            sleep 10

        done

        echo "Hive readiness failed"
        exit 1
        """
    )

    hive_validation = python_job(
        "register_and_validate_hive",
        "hive/phase6_validate.py"
    )

    final_validation = PythonOperator(
        task_id="verify_published_snapshot",
        python_callable=verify_snapshot
    )

    end = EmptyOperator(task_id="end")

    (
        start
        >> environment
        >> sensor
        >> kafka_check
        >> stop_hive
        >> bronze
        >> bronze_validation
        >> web_silver
        >> web_gold
        >> web_validation
        >> ecommerce_silver
        >> ecommerce_gold
        >> ecommerce_validation
        >> hive_export
        >> start_hive
        >> hive_ready
        >> hive_validation
        >> final_validation
        >> end
    )
