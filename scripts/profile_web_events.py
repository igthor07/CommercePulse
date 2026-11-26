
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def profile_web_events(spark):

    events = spark.read.parquet(
        "datasets/raw/events_50M.parquet"
    )

    report = {}

    # Basic dataset information

    report["total_events"] = events.count()
    report["expected_events"] = 50000000
    report["schema"] = events.dtypes

    # Missing values

    report["missing_values"] = events.select([
        F.count(
            F.when(F.col(c).isNull(), c)
        ).alias(c)
        for c in events.columns
    ]).first().asDict()

    # Duplicate event IDs

    report["duplicate_event_ids"] = events.groupBy(
        "event_id"
    ).count().filter(
        F.col("count") > 1
    ).count()

    # Timestamp conversion

    events = events.withColumn(
        "parsed_timestamp",
        F.expr("try_cast(event_timestamp as timestamp)")
    )

    report["invalid_timestamps"] = events.filter(
        F.col("event_timestamp").isNotNull() &
        F.col("parsed_timestamp").isNull()
    ).count()

    # Date coverage

    report["date_coverage"] = events.agg(
        F.min("parsed_timestamp").alias("earliest"),
        F.max("parsed_timestamp").alias("latest")
    ).first().asDict()

    # Unique users and sessions

    report["unique_entities"] = events.agg(
        F.countDistinct("user_id").alias("unique_users"),
        F.countDistinct("session_id").alias("unique_sessions")
    ).first().asDict()

    # Event type distribution

    report["event_types"] = [
        r.asDict()
        for r in events.groupBy(
            "event_type"
        ).count().orderBy(F.desc("count")).collect()
    ]

    # Device distribution

    report["device_distribution"] = [
        r.asDict()
        for r in events.groupBy(
            "device_type"
        ).count().collect()
    ]

    # Monthly distribution

    report["monthly_distribution"] = [
        r.asDict()
        for r in events.groupBy(
            F.year("parsed_timestamp").alias("year"),
            F.month("parsed_timestamp").alias("month")
        ).count().orderBy("year", "month").collect()
    ]

    # Session duration statistics

    report["duration_statistics"] = [
        r.asDict()
        for r in events.select(
            "session_duration_sec"
        ).describe().collect()
    ]

    # Session duration percentiles

    report["duration_percentiles"] = events.approxQuantile(
        "session_duration_sec",
        [0.25, 0.50, 0.75, 0.95, 0.99, 0.999],
        0.001
    )

    # Duration anomalies

    report["duration_anomalies"] = events.agg(
        F.sum(
            F.when(F.col("session_duration_sec") < 0, 1)
            .otherwise(0)
        ).alias("negative"),
        F.sum(
            F.when(F.col("session_duration_sec") > 3600, 1)
            .otherwise(0)
        ).alias("above_1_hour"),
        F.sum(
            F.when(F.col("session_duration_sec") > 86400, 1)
            .otherwise(0)
        ).alias("above_24_hours")
    ).first().asDict()

    # Session-user consistency

    report["multi_user_sessions"] = events.groupBy(
        "session_id"
    ).agg(
        F.min("user_id").alias("min_user"),
        F.max("user_id").alias("max_user")
    ).filter(
        F.col("min_user") != F.col("max_user")
    ).count()

    # Most visited pages

    report["top_pages"] = [
        r.asDict()
        for r in events.filter(
            F.col("event_type") == "page_view"
        ).groupBy("page_url").count().orderBy(
            F.desc("count")
        ).limit(20).collect()
    ]

    # Events by device

    report["events_by_device"] = [
        r.asDict()
        for r in events.groupBy(
            "event_type", "device_type"
        ).count().collect()
    ]

    return report


if __name__ == "__main__":

    import json

    spark = SparkSession.builder.appName(
        "CommercePulse Web Events Profiling"
    ).master("local[2]").config(
        "spark.sql.shuffle.partitions", "16"
    ).getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print(json.dumps(
            profile_web_events(spark),
            indent=4,
            default=str
        ))
    finally:
        spark.stop()
