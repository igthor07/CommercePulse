import tempfile
from pathlib import Path

import pyarrow.parquet as pq

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Configuration

SOURCE_PATH = "datasets/raw/events_50M.parquet"
BRONZE_PATH = "datasets/bronze/web_events"
import argparse

parser = argparse.ArgumentParser()

parser.add_argument(
    "--limit",
    type=int,
    default=1000000
)

parser.add_argument(
    "--partition-counts",
    type=int,
    nargs=3,
    default=[333184, 333255, 333561]
)

args = parser.parse_args()

LIMIT = args.limit

EXPECTED_PARTITIONS = dict(
    enumerate(args.partition_counts)
)

if LIMIT <= 0 or any(n < 0 for n in args.partition_counts):
    parser.error("Invalid record counts")

if sum(args.partition_counts) != LIMIT:
    parser.error("Partition counts must equal total records")

EVENT_COLUMNS = [
    "event_id",
    "session_id",
    "user_id",
    "event_type",
    "page_url",
    "device_type",
    "event_timestamp",
    "session_duration_sec"
]

# Initialize Spark

spark = SparkSession.builder \
    .appName("CommercePulse-Bronze-Validation") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

try:

    # Extract the exact source records in file order

    with tempfile.TemporaryDirectory() as temp_dir:

        reference_path = str(
            Path(temp_dir) / "reference.parquet"
        )

        parquet_file = pq.ParquetFile(SOURCE_PATH)

        remaining = LIMIT

        print("Preparing source reference data...")

        with pq.ParquetWriter(
            reference_path,
            parquet_file.schema_arrow
        ) as writer:

            for batch in parquet_file.iter_batches(
                batch_size=100000
            ):

                if remaining == 0:
                    break

                selected = batch.slice(
                    0, min(batch.num_rows, remaining)
                )

                writer.write_batch(selected)

                remaining -= selected.num_rows

        if remaining != 0:
            raise RuntimeError("Insufficient source records")

        # Read source and Bronze records

        source = spark.read.parquet(reference_path)
        bronze = spark.read.parquet(BRONZE_PATH)

        source = source.withColumn(
            "session_duration_sec",
            F.col("session_duration_sec").cast("long")
        ).select(*EVENT_COLUMNS)

        bronze_payload = bronze.select(*EVENT_COLUMNS)

        # Check record counts and event uniqueness

        source_count = source.count()
        bronze_count = bronze.count()

        unique_ids = bronze.select(
            "event_id"
        ).distinct().count()

        duplicates = bronze_count - unique_ids

        null_ids = bronze.filter(
            F.col("event_id").isNull()
        ).count()

        # Compare all eight payload fields

        print("Comparing source and Bronze records...")

        missing = source.exceptAll(
            bronze_payload
        ).count()

        unexpected = bronze_payload.exceptAll(
            source
        ).count()

        # Check Kafka event key

        key_mismatches = bronze.filter(
            ~F.col("event_id").eqNullSafe(
                F.col("event_key")
            )
        ).count()

        # Check Kafka partition and offset information

        partition_stats = bronze.groupBy(
            "partition"
        ).agg(
            F.count("*").alias("records"),
            F.countDistinct("offset").alias("unique_offsets"),
            F.min("offset").alias("min_offset"),
            F.max("offset").alias("max_offset")
        )

        rows = partition_stats.collect()

        partition_valid = (
            {r["partition"] for r in rows}
            == set(EXPECTED_PARTITIONS)
        )

        for row in rows:

            expected = EXPECTED_PARTITIONS.get(
                row["partition"]
            )

            partition_valid = partition_valid and (
                expected is not None
                and row["records"] == expected
                and row["unique_offsets"] == expected
                and row["min_offset"] == 0
                and row["max_offset"] == expected - 1
            )

        # Print validation results

        print("\n===== BRONZE VALIDATION SUMMARY =====")

        print("Source records:", source_count)
        print("Bronze records:", bronze_count)
        print("Unique event IDs:", unique_ids)
        print("Duplicate event IDs:", duplicates)
        print("Null event IDs:", null_ids)
        print("Missing source records:", missing)
        print("Unexpected Bronze records:", unexpected)
        print("Event key mismatches:", key_mismatches)
        print("Partition validation:", partition_valid)

        print("\n===== PARTITION DISTRIBUTION =====")

        partition_stats.orderBy("partition").show(
            truncate=False
        )

        print("\n===== BRONZE SAMPLE =====")

        bronze.select(
            "event_id",
            "event_type",
            "device_type",
            "partition",
            "offset"
        ).show(5, truncate=False)

        if (
            source_count == LIMIT
            and bronze_count == LIMIT
            and unique_ids == LIMIT
            and duplicates == 0
            and null_ids == 0
            and missing == 0
            and unexpected == 0
            and key_mismatches == 0
            and partition_valid
        ):
            print("\nBRONZE VALIDATION PASSED")

        else:
            raise RuntimeError("BRONZE VALIDATION FAILED")

finally:
    spark.stop()
