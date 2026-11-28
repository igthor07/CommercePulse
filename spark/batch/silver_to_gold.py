"""Steps 128-130: business aggregates over the accepted web-event snapshot."""
from pyspark import StorageLevel
from pyspark.sql import functions as F
from phase4_common import (SILVER, GOLD, start_spark, read_delta, write_delta,
                           calendar_rows, count_if)


def measures():
    return [F.count('*').alias('total_events'),
            F.countDistinct('user_id').alias('active_users'),
            F.countDistinct(F.struct('user_id', 'session_id')).alias('observed_session_keys'),
            count_if(F.col('event_type') == 'purchase').alias('purchase_events')]


def main():
    spark = start_spark('CommercePulse-Silver-to-Gold')
    silver = None
    try:
        # Gold does not require raw JSON or Kafka metadata.
        silver = read_delta(spark, SILVER).select('event_date', 'event_timestamp', 'user_id',
            'session_id', 'device_type', 'event_type', 'session_duration_sec').persist(StorageLevel.DISK_ONLY)
        print('Silver input:', silver.count(), flush=True)
        daily = silver.groupBy('event_date').agg(*measures())
        device = silver.groupBy('event_date', 'device_type').agg(*measures())
        event_type = silver.groupBy('event_date', 'event_type').agg(*measures())
        sessions = (silver.groupBy('user_id', 'session_id').agg(
            F.count('*').alias('total_events'),
            count_if(F.col('event_type') == 'purchase').alias('purchase_events'),
            F.min('event_timestamp').alias('first_observed_event'),
            F.max('event_timestamp').alias('last_observed_event'),
            F.max('session_duration_sec').alias('max_reported_duration_sec'))
            .withColumn('observed_span_seconds', F.col('last_observed_event').cast('long') -
                        F.col('first_observed_event').cast('long')))
        calendar = spark.createDataFrame(calendar_rows(), ['festival', 'festival_date', 'window_start', 'window_end'])
        festive = (silver.join(F.broadcast(calendar),
                    F.col('event_date').between(F.col('window_start'), F.col('window_end')), 'inner')
                   .groupBy('festival', 'festival_date', 'window_start', 'window_end')
                   .agg(*measures(), F.countDistinct('event_date').alias('observed_event_days')))
        for name, df in [('daily_engagement', daily), ('daily_device', device),
                         ('daily_event_type', event_type), ('session_summary', sessions),
                         ('festive_engagement', festive)]:
            write_delta(spark, df, GOLD / name)
        print('SILVER TO GOLD COMPLETED', flush=True)
    finally:
        if silver is not None:
            silver.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
