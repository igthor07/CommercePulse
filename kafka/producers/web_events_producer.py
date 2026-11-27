import argparse
import json
import time
import pyarrow.parquet as pq

from itertools import islice
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient

# Configuration

BOOTSTRAP_SERVER = "localhost:9092"
TOPIC = "commercepulse.web.events.raw"
FILE_PATH = "datasets/raw/events_50M.parquet"
BATCH_SIZE = 10000

# Command-line arguments

parser = argparse.ArgumentParser()

parser.add_argument("--start-index", type=int, required=True)
parser.add_argument("--max-events", type=int, default=1000)
parser.add_argument("--rate", type=int, default=1000)

args = parser.parse_args()

if args.start_index < 0 or args.max_events <= 0 or args.rate < 0:
    parser.error("Invalid ingestion parameters")

# Verify topic availability

admin = AdminClient({
    "bootstrap.servers": BOOTSTRAP_SERVER
})

metadata = admin.list_topics(timeout=10)
topic = metadata.topics.get(TOPIC)

if topic is None or topic.error is not None:
    raise RuntimeError("Raw Kafka topic unavailable")

# Create producer

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVER,
    "acks": "all",
    "enable.idempotence": True,
    "compression.type": "lz4",
    "message.timeout.ms": 30000
})

sent = 0
delivered = 0
failed = 0

# Delivery callback

def delivery_report(err, msg):
    global delivered, failed

    if err is not None:
        failed += 1
        print("Delivery failed:", err)
    else:
        delivered += 1

# Open dataset

parquet_file = pq.ParquetFile(FILE_PATH)

total_records = parquet_file.metadata.num_rows

if args.start_index + args.max_events > total_records:
    raise ValueError("Requested range exceeds dataset size")

# Generate records in batches

def read_events():
    for batch in parquet_file.iter_batches(
        batch_size=BATCH_SIZE
    ):
        yield from batch.to_pylist()

# Select requested record range

events = islice(
    read_events(),
    args.start_index,
    args.start_index + args.max_events
)

print("\n===== PRODUCER CONFIGURATION =====")
print("Available records:", total_records)
print("Starting index:", args.start_index)
print("Maximum events:", args.max_events)
print("Target rate:", args.rate or "Unlimited")

start_time = time.perf_counter()
next_send = start_time

# Publish events

for event in events:

    # Control publishing speed

    if args.rate > 0:
        delay = next_send - time.perf_counter()

        if delay > 0:
            time.sleep(delay)

        next_send = time.perf_counter() + 1 / args.rate

    while True:
        try:
            producer.produce(
                topic=TOPIC,
                key=event["event_id"],
                value=json.dumps(event),
                callback=delivery_report
            )

            sent += 1
            break

        except BufferError:
            producer.poll(0.1)

    producer.poll(0)

    if sent % 1000 == 0:
        print("Events queued:", sent)

# Finish pending deliveries

pending = producer.flush(40)

elapsed = time.perf_counter() - start_time

print("\n===== INGESTION SUMMARY =====")
print("Events queued:", sent)
print("Events delivered:", delivered)
print("Failed deliveries:", failed)
print("Pending messages:", pending)
print("Time taken:", round(elapsed, 2), "seconds")
print("Throughput:", round(delivered / elapsed, 2), "events/sec")

if failed or pending or delivered != args.max_events:
    raise RuntimeError("Incomplete ingestion")

print("Next starting index:", args.start_index + sent)
print("Ingestion completed successfully!")
