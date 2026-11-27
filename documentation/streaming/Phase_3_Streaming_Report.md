# CommercePulse - Phase 3: PySpark Structured Streaming

## Objective

Consume historical web events from Apache Kafka using
PySpark Structured Streaming and persist structured
records into Bronze Parquet storage.

## Technology Stack

- Python 3.12.3
- OpenJDK 21.0.13.1
- PySpark 3.5.9
- Apache Kafka 3.9.1
- PyArrow
- Apache Parquet
- Snappy compression

## Kafka-Spark Connector

org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9

All 11 dependencies were successfully downloaded
and cached through Apache Ivy.

## Streaming Configuration

- Spark master: local[2]
- Shuffle partitions: 2
- Kafka endpoint: localhost:9092
- Topic: commercepulse.web.events.raw
- Starting offsets: earliest
- Maximum offsets per trigger: 100000
- Trigger: AvailableNow
- Output mode: append
- Fail on data loss: true
- Output format: Parquet

## Storage Locations

- Bronze: datasets/bronze/web_events
- Checkpoint: checkpoints/web_events_bronze

## Implementation Flow

1. Establish Kafka-to-Spark connectivity.
2. Create a streaming DataFrame.
3. Convert binary Kafka messages into JSON strings.
4. Define the eight-field event schema.
5. Deserialize JSON using from_json.
6. Extract individual event fields.
7. Preserve Kafka metadata and raw JSON.
8. Process records in micro-batches.
9. Persist records into Bronze Parquet storage.
10. Save streaming progress using checkpoints.

## Bronze Schema

Original fields:

- event_id
- session_id
- user_id
- event_type
- page_url
- device_type
- event_timestamp
- session_duration_sec

Additional metadata and audit fields:

- event_key
- topic
- partition
- offset
- kafka_timestamp
- raw_json

Total columns: 14

## Initial Streaming Results

- Source records: 1000000
- Bronze records: 1000000
- Committed micro-batches: 11
- Complete payload validation: passed

## Restart Recovery Test

The streaming application was restarted without
publishing new Kafka events.

- New records processed: 0
- Bronze records after restart: 1000000
- Duplicate event IDs: 0
- Complete payload validation: passed

## Incremental Processing Test

Published the next 10000 source records into Kafka
and restarted Spark using the existing checkpoint.

- Previously processed records: 1000000
- Newly processed records: 10000
- Incremental processing rate: 1670.84 records/sec
- Final Bronze records: 1010000
- Complete payload validation: passed

## Final Validation Results

| Metric | Result |
|---|---:|
| Source records | 1010000 |
| Bronze records | 1010000 |
| Unique event IDs | 1010000 |
| Duplicate event IDs | 0 |
| Null event IDs | 0 |
| Missing source records | 0 |
| Unexpected Bronze records | 0 |
| Event key mismatches | 0 |
| Partition validation | Passed |

All eight original payload fields were compared
using bidirectional exceptAll operations.

## Final Partition Distribution

| Partition | Initial | Additional | Final |
|---|---:|---:|---:|
| 0 | 333184 | 3256 | 336440 |
| 1 | 333255 | 3322 | 336577 |
| 2 | 333561 | 3422 | 336983 |
| Total | 1000000 | 10000 | 1010000 |

## Final Storage and Checkpoint Results

- Bronze storage size: 98 MB approximately
- Physical Parquet files: 36
- Total committed micro-batches: 12
- Last committed batch ID: 11

Final committed Kafka offsets:

- Partition 0: 336440
- Partition 1: 336577
- Partition 2: 336983

## Implementation Scripts

- spark/streaming/kafka_to_bronze.py
- scripts/validate_bronze.py

## Reproduction Commands

Run streaming:

    python spark/streaming/kafka_to_bronze.py

Validate final Bronze records:

    python scripts/validate_bronze.py \
      --limit 1010000 \
      --partition-counts 336440 336577 336983

## Limitations

- Local execution using a single Kafka broker.
- Java 21 worked locally but is not an officially
  documented Java version for Spark 3.5.
- AvailableNow processes available data and terminates.
- Restart recovery was tested under controlled conditions.
- Sudden application crashes and broker failures
  have not been tested.
- Processing throughput represents one incremental batch.
- Data cleaning and business transformations are pending.
- Bronze storage currently uses Parquet, not Delta Lake.

## Handoff to Phase 4

Bronze contains 1010000 validated web events.

The next unused source record index is 1010000.

Phase 4 will implement Medallion Architecture,
data quality rules, Silver transformations and
Gold analytical datasets.
