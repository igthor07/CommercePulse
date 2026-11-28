# CommercePulse — Phase 6 Apache Hive Integration

## Actual execution results

- Validated snapshot: `r20261128_152735_bae5e766`
- Hive: Apache Hive 4.0.0 Docker image; standalone HiveServer2 + embedded Derby metastore.
- Hive execution: local MapReduce (deprecated engine, used for this single-machine lab).
- E-commerce database: `commercepulse_ecommerce_r20261128_152735_bae5e766`
- Web database: `commercepulse_web_r20261128_152735_bae5e766`
- External Parquet tables validated: 17
- Order fact year/month partitions validated: 32
- Delta versions pinned before export; no original Delta files modified.
- Delta → Parquet readback → Hive row counts and selected sums: PASS.
- Hive external table location/type, partition inventory and table inventories: PASS.
- Fact and sales KPI reconciliation; full-scope sales aggregate reconciliation: PASS.
- Web daily, device, event-type and observed-session totals reconciliation: PASS.
- Sample analytical SQL executed through Beeline: PASS.

## Table reconciliation

| Database family | Table | Delta version | Hive rows | Phase 4/5 reference rows | Result |
|---|---|---:|---:|---:|---|
| web | daily_engagement | 0 | 943 | 943 | PASS |
| web | daily_device | 0 | 2,829 | 2,829 | PASS |
| web | daily_event_type | 0 | 9,430 | 9,430 | PASS |
| web | session_summary | 0 | 1,010,000 | 1,010,000 | PASS |
| web | festive_engagement | 0 | 7 | 7 | PASS |
| ecommerce | order_fact | 0 | 956,777 | 956,777 | PASS |
| ecommerce | sales_kpis | 0 | 1 | 1 | PASS |
| ecommerce | monthly_sales | 0 | 32 | 32 | PASS |
| ecommerce | regional_sales | 0 | 6 | 6 | PASS |
| ecommerce | segment_sales | 0 | 4 | 4 | PASS |
| ecommerce | order_status | 0 | 4 | 4 | PASS |
| ecommerce | festival_sales | 0 | 7 | 7 | PASS |
| ecommerce | matched_ytd_sales | 0 | 3 | 3 | PASS |
| ecommerce | category_sales | 0 | 6 | 6 | PASS |
| ecommerce | refunds_by_reason | 0 | 24 | 24 | PASS |
| ecommerce | support_summary | 0 | 24 | 24 | PASS |
| ecommerce | session_conversion | 0 | 15 | 15 | PASS |

## Business results from Hive

| Metric | Actual |
|---|---:|
| orders | 956,777 |
| delivered_orders | 901,762 |
| gross_delivered_sales | 412,227,661.50 |
| delivered_refunds | 35,640,502.85 |
| net_delivered_sales | 376,587,158.65 |
| Web events | 1,010,000 |
| Web purchase events | 15,075 |

## Scope and limitations

- Hive reads independent Parquet serving snapshots, not Delta transaction directories. Delta remains authoritative.
- Snapshots are version-pinned per table, not a cross-table atomic transaction. Run after upstream ETL completes, without concurrent writers.
- Each run creates a new namespace and immutable-by-convention export. Old snapshots are retained; no automatic deletion or refresh.
- Validation checks row counts and selected sums, not every cell or every derived KPI. The reference rows are historical context, not a requirement for future refreshes.
- Synthetic independent datasets are never joined. Currency is unspecified; purchase events are not orders or revenue. 2026 order observations end on August 18 in the original snapshot.
- Local filesystem, no HDFS/YARN or multi-node cluster; local MR is a teaching configuration, not a production recommendation.
- Embedded Derby is for one HiveServer2 instance. No production authentication or TLS; host port bound to loopback only.
- Hive export volume is writable for metadata/location compatibility; the original Bronze/Silver/Gold paths are not mounted into Hive.
- Git commit/push and restart persistence testing are separate tasks.

## References

- https://hive.apache.org/docs/latest/admin/setting-up-hive-with-docker/
- https://hive.apache.org/docs/latest/language/languagemanual-ddl/
- https://hive.apache.org/development/gettingstarted-latest/

## Runtime troubleshooting and recovery

- All 17 Gold Delta tables were exported successfully.
- The automatic HiveServer2 readiness check became blocked
  inside the docker compose exec command.
- Verified HiveServer2 connectivity manually using Beeline
  and SELECT 1.
- Investigated blocked processes using ps and pstree.
- Terminated the blocked installer and Docker client processes
  without stopping the Hive container.
- Replaced docker compose exec with direct docker exec.
- Increased the readiness timeout to 90 seconds, with
  a 5-second forced termination grace period.
- Created the missing Beeline configuration directory.
- Resumed registration and validation using phase6_validate.py.
- Reused the existing Parquet snapshot without repeating exports.
- All 17 external tables and 32 partitions passed validation.
- The exact underlying cause of the stopped Docker client
  processes remains unconfirmed.

## Final resource verification

| Metric | Actual |
|---|---:|
| Export snapshot storage | 80 MiB |
| Hive container memory usage | 1.331 GiB |
| Hive container memory limit | 7.653 GiB |
| Memory utilization | 17.40% |
| CPU utilization | 0.73% |
| External tables | 17 |
| Databases | 2 |
| Registered monthly partitions | 32 |

Resource measurements represent point-in-time observations,
not peak processing consumption.

Phase 5 GitHub commit verified: 396b802.

Phase 6 end-to-end validation: PASS.
