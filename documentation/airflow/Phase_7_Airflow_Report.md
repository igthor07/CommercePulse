# CommercePulse — Phase 7 Apache Airflow Orchestration

## Infrastructure

- Apache Airflow 3.4.0
- Python 3.12.3
- Native WSL installation
- Separate Airflow virtual environment
- SQLite metadata database
- LocalExecutor
- Airflow UI: localhost:8080

## Implementation

- Smoke test DAG: commercepulse_smoke_test
- Master DAG: commercepulse_master_etl
- Smoke test tasks: 4
- Master pipeline tasks: 19
- BashOperator
- PythonOperator
- EmptyOperator
- PythonSensor
- Sequential task execution
- Manual DAG triggering
- Spark checkpoint reuse
- Kafka baseline offset verification
- Automated Hive snapshot publication

## Actual execution results

| Metric | Result |
|---|---:|
| Successful DAG runs | 2 |
| Smoke test tasks passed | 4/4 |
| Master ETL tasks passed after recovery | 19/19 |
| Total successful task instances | 23 |
| Existing Kafka events | 1,010,000 |
| Hive external tables | 17 |
| Hive monthly partitions | 32 |
| New Kafka events published | 0 |

## Failure investigation and recovery

The initial master DAG completed 15 tasks successfully
but failed at wait_for_hive.

HiveServer2 encountered a stale PID startup problem
after the existing container was restarted.

Investigation confirmed:
- Container exit code: 1
- OOMKilled: false
- Derby schema initialization: successful

The Hive container was recreated while preserving
its persistent Derby metastore.

Only four affected Airflow tasks were cleared:
- wait_for_hive
- register_and_validate_hive
- verify_published_snapshot
- end

The first 15 successful tasks were not repeated.

The existing master DAG subsequently reached success.

## Unexpected laptop shutdown

After restarting WSL, Docker and Airflow,
the successful DAG execution history was preserved.

The validated Hive snapshot was also preserved.

## Permanent Hive startup fix

Replaced docker start with:

docker compose -f docker/hive-compose.yml up -d --force-recreate --no-deps hive

Targeted restart test:
- Container recreation: PASS
- Readiness check: PASS on attempt 2
- Both Phase 6 databases preserved
- Both Phase 7 databases preserved

## Validated snapshot

r20261128_183825_906bd38c

## Resource management

- Sequential Spark execution
- Spark driver heap: 3 GB
- Temporary Hive shutdown during Spark processing
- Separate Airflow and Spark environments
- Runtime validation reports stored under logs/phase7/

## Limitations

- Local development configuration, not production.
- Scheduling remains manual.
- Automatic task retries remain disabled.
- Incremental Kafka publishing is not automated.
- Kafka baseline is fixed to the existing 1,010,000 events.
- The original master run required manual recovery.
- Corrected Hive startup passed targeted testing.
- A complete unattended run with the corrected DAG
  remains untested.
- Comprehensive crash recovery testing remains pending.

## Final result

End-to-end orchestration with targeted failure recovery: PASS.
