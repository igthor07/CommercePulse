# CommercePulse - Phase 2 Kafka Ingestion

## Objective

Replay historical e-commerce web events from a
Parquet dataset into Apache Kafka for downstream
stream processing using PySpark.

## Technology Stack

- Docker Desktop
- Apache Kafka 3.9.1
- KRaft architecture
- Python 3.12
- PyArrow
- confluent-kafka

## Kafka Configuration

- Brokers: 1
- Broker ID: 1
- Partitions: 3
- Replication factor: 1
- External endpoint: localhost:9092
- Internal endpoint: kafka:29092
- Testing topic: commercepulse.web.events
- Raw topic: commercepulse.web.events.raw
- Compression: LZ4
- Producer acknowledgements: all
- Producer idempotence: enabled
- Storage: Docker named volume

## Data Source

- File: datasets/raw/events_50M.parquet
- Total records: 50,000,000
- Published and validated records: 1,000,000
- Dataset coverage: 2%
- Message format: JSON
- Partitioning key: event_id

## Producer Benchmark Results

| Events Published | Rate Limit | Throughput (events/sec) |
|---:|---:|---:|
| 9,000 | 1,000/sec | 857.61 |
| 90,000 | Unlimited | 109873.78 |
| 900,000 | Unlimited | 146840.76 |

## Final Consumer Validation

- Source records: 1,000,000
- Unique source IDs: 1,000,000
- Kafka records: 1,000,000
- Unique Kafka IDs: 1,000,000
- Duplicate events: 0
- Missing source records: 0
- Unexpected Kafka records: 0
- Validation time: 8.03 seconds
- Consumer throughput: 124510.46 events/sec

## Partition Distribution

| Partition | Events |
|---|---:|
| 0 | 333184 |
| 1 | 333255 |
| 2 | 333561 |
| Total | 1000000 |

## Issues Encountered and Resolved

1. Docker was initially unavailable inside WSL.
   Resolved by enabling Docker Desktop WSL integration.

2. Kafka encountered a storage permission error.
   Resolved by assigning the Kafka volume directory
   ownership to UID and GID 1000.

3. Sequential event ID validation failed for one record.
   The source contained an ID with an additional suffix.
   Resolved by comparing actual Parquet source IDs
   against consumed Kafka IDs.

## Limitations

- Single broker does not provide fault tolerance.
- Historical events are replayed in file order.
- Producer restart checkpoints are not implemented.
- Replaying the same range can introduce duplicates.
- Benchmarks represent short local ingestion tests.
- Validation compares event IDs, not every payload field.
- Full 50-million-event ingestion is pending.

## Replay Configuration

The producer accepts:

- --start-index
- --max-events
- --rate

The next unused source record index is 1000000.

## Conclusion

Kafka ingestion and consumption have been successfully
implemented and validated for one million web events.

The next phase integrates Kafka with PySpark
Structured Streaming.
