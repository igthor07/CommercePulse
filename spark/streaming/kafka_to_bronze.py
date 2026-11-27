from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)

# Configuration

BOOTSTRAP_SERVER = "localhost:9092"
TOPIC = "commercepulse.web.events.raw"

BRONZE_PATH = "datasets/bronze/web_events"
CHECKPOINT_PATH = "checkpoints/web_events_bronze"

# Initialize Spark

spark = SparkSession.builder \
    .appName("CommercePulse-Kafka-to-Bronze") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Define event schema

event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("page_url", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("session_duration_sec", LongType(), True)
])

try:

    # Read Kafka stream

    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVER) \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "earliest") \
        .option("maxOffsetsPerTrigger", 100000) \
        .option("failOnDataLoss", "true") \
        .load()

    # Decode Kafka messages

    json_df = kafka_df.select(
        col("key").cast("string").alias("event_key"),
        col("value").cast("string").alias("raw_json"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp")
    )

    # Deserialize JSON

    parsed_df = json_df.withColumn(
        "event",
        from_json(col("raw_json"), event_schema)
    )

    # Prepare Bronze records

    bronze_df = parsed_df.select(
        "event.*",
        "event_key",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "raw_json"
    )

    # Display schema

    print("\n===== BRONZE SCHEMA =====")
    bronze_df.printSchema()

    # Start streaming query

    query = bronze_df.writeStream \
        .queryName("commercepulse_bronze") \
        .format("parquet") \
        .outputMode("append") \
        .option("path", BRONZE_PATH) \
        .option("checkpointLocation", CHECKPOINT_PATH) \
        .trigger(availableNow=True) \
        .start()

    print("\nStreaming query started!")

    query.awaitTermination()

    # Display micro-batch statistics

    print("\n===== MICRO-BATCH SUMMARY =====")

    total_records = 0

    for progress in query.recentProgress:

        records = progress["numInputRows"]
        total_records += records

        print(
            "Batch:", progress["batchId"],
            "| Records:", records,
            "| Processing rate:",
            round(progress["processedRowsPerSecond"], 2)
        )

    print("\nTotal records in recent batches:", total_records)
    print("Bronze location:", BRONZE_PATH)
    print("Checkpoint location:", CHECKPOINT_PATH)
    print("Streaming query completed successfully!")

finally:
    spark.stop()
