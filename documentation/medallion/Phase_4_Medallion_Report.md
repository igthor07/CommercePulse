# CommercePulse — Phase 4 Medallion Architecture

## Implementation

- Bronze: existing Parquet snapshot, not modified.
- Silver: standardized Delta records; invalid/conflicting records and extra identical duplicates preserved in quarantine.
- Gold: daily, device, event type, observed session keys and festive-window aggregates.
- Local full-snapshot writes; overwrite creates new Delta versions, not duplicate appends.

## Actual validation results

| Metric | Actual |
|---|---:|
| Bronze rows | 1,010,000 |
| Silver rows | 1,010,000 |
| Quarantine rows | 0 |
| Purchase events in Silver | 15,075 |
| Silver Delta version | 0 |
| Bronze lineage/raw JSON multiset reconciliation | PASS |
| Silver required fields and unique event IDs | PASS |
| Gold event/purchase total reconciliation | PASS |
| Festival window reconciliation | PASS |
| Versioned Silver read | PASS |

## Gold tables

| Table | Rows | Events | Purchase events |
|---|---:|---:|---:|
| daily_engagement | 943 | 1,010,000 | 15,075 |
| daily_device | 2,829 | 1,010,000 | 15,075 |
| daily_event_type | 9,430 | 1,010,000 | 15,075 |
| session_summary | 1,010,000 | 1,010,000 | 15,075 |
| festive_engagement | 7 | 112,442 | 1,673 |

## Rejection reasons (may overlap)

- None

## Silver quality flags (may overlap)

- DURATION_ABOVE_24_HOURS: 44
- DURATION_ABOVE_ONE_HOUR: 3,258

## Limitations and design decisions

- UTC is a processing convention; the original source timezone is unconfirmed.
- Long durations are retained and flagged, not treated as automatically invalid.
- Conflicting duplicate IDs are quarantined; exact duplicates keep the lowest Kafka coordinate.
- Session key (user_id, session_id) is a candidate grouping, not a proven customer journey.
- Purchase events are not orders, revenue or conversion rates.
- Festival windows are +/- 7 days around selected holiday dates; counts reflect observed events only, not full population activity or causal effects.
- Holiday dates: official Himachal Pradesh 2024, Goa 2025 and CAG 2026 calendars (see phase4_common.py).
- Single local writer; Delta transactions are per table, not atomic across the pipeline.
- Gold checks cover totals, key uniqueness and festive reconciliation, not every derived metric.
- No live Kafka ingestion, distributed cluster, Hive or Airflow execution in this phase.
- Git commit and push must be performed and verified separately.

## Runtime troubleshooting and optimization

- Initial Bronze-to-Silver execution failed with
  java.lang.OutOfMemoryError: Java heap space.
- Increased Spark driver heap to 3 GB.
- Reduced in-memory columnar batch size to 1000.
- Changed DataFrame persistence to StorageLevel.DISK_ONLY.
- Updated the setup script with default memory configuration.
- Successfully reran all ETL and validation scripts.
- Bronze data and Kafka checkpoints remained unchanged.

## Final storage consumption

| Layer/Table | Disk usage |
|---|---:|
| Bronze | 98 MiB |
| Silver | 109 MiB |
| Quarantine | 8 KiB |
| Gold daily device | 32 KiB |
| Gold daily engagement | 16 KiB |
| Gold daily event type | 64 KiB |
| Gold festive engagement | 8 KiB |
| Gold session summary | 35 MiB |

All seven Delta transaction log directories were verified.
