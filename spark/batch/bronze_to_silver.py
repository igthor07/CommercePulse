"""Steps 121-125: full-snapshot standardization, quality checks and Delta writes."""
from pyspark import StorageLevel
from pyspark.sql import Window, functions as F
from phase4_common import (BRONZE, SILVER, QUARANTINE, RULES, PAYLOAD, LINEAGE,
                           KEY, EXPECTED, start_spark, write_delta, check)


def blank(name):
    return F.col(name).isNull() | (F.trim(F.col(name)) == '')


def tags(expressions):
    return F.filter(F.array(*expressions), lambda x: x.isNotNull())


def reason(condition, label):
    return F.when(condition, F.lit(label))


def main():
    spark = start_spark('CommercePulse-Bronze-to-Silver')
    bronze = classified = None
    try:
        bronze = spark.read.parquet(str(BRONZE)).persist(StorageLevel.DISK_ONLY)
        check(set(PAYLOAD + LINEAGE).issubset(bronze.columns), 'Bronze schema missing required columns')
        total = bronze.count()
        check(total == EXPECTED, f'Expected {EXPECTED} Bronze rows; found {total}')
        print('Bronze input:', total, flush=True)
        # Preserve original values before standardization, for conflict detection and quarantine.
        df = bronze.withColumn('original_event', F.struct(*PAYLOAD))
        df = df.withColumn('event_timestamp_raw', F.col('event_timestamp'))
        for name in RULES['trim_columns']:
            df = df.withColumn(name, F.trim(F.col(name)))
        for name in RULES['lowercase_columns']:
            df = df.withColumn(name, F.lower(F.col(name)))
        df = (df.withColumn('event_timestamp', F.try_to_timestamp(F.col('event_timestamp_raw')))
              .withColumn('event_date', F.to_date('event_timestamp')))
        # Detect conflicts by normalized ID but compare ALL original payload fields.
        duplicates = (df.filter(~blank('event_id')).groupBy('event_id').count()
                      .filter(F.col('count') > 1).select('event_id'))
        duplicate_groups = duplicates.count()
        print('Duplicate ID groups:', duplicate_groups, flush=True)
        if duplicate_groups:
            variants = (df.join(duplicates, 'event_id', 'inner').groupBy('event_id')
                        .agg(F.countDistinct('original_event').alias('payload_variants')))
            df = df.join(variants, 'event_id', 'left').fillna({'payload_variants': 1})
            order = Window.partitionBy('event_id').orderBy(*KEY)
            df = df.withColumn('duplicate_rank', F.row_number().over(order))
        else:
            df = df.withColumn('payload_variants', F.lit(1)).withColumn('duplicate_rank', F.lit(1))
        rules = []
        for name in RULES['required_fields']:
            if name == 'event_timestamp':
                rules.append(reason(F.col(name).isNull(), 'MISSING_OR_INVALID_TIMESTAMP'))
            else:
                rules.append(reason(blank(name), 'MISSING_' + name.upper()))
        rules += [
            reason(F.col('session_duration_sec') < RULES['minimum_duration_seconds'], 'NEGATIVE_DURATION'),
            reason(F.col('payload_variants') > 1, 'CONFLICTING_EVENT_ID'),
            reason((F.col('payload_variants') == 1) & (F.col('duplicate_rank') > 1), 'DUPLICATE_IDENTICAL')
        ]
        flags = []
        for name in RULES['optional_fields']:
            condition = F.col(name).isNull() if name == 'session_duration_sec' else blank(name)
            flags.append(reason(condition, 'MISSING_' + name.upper()))
        flags += [
            reason(F.col('session_duration_sec') > RULES['duration_warning_seconds'], 'DURATION_ABOVE_ONE_HOUR'),
            reason(F.col('session_duration_sec') > RULES['duration_severe_warning_seconds'], 'DURATION_ABOVE_24_HOURS')
        ]
        classified = (df.withColumn('rejection_reasons', tags(rules))
                      .withColumn('quality_flags', tags(flags))
                      .persist(StorageLevel.DISK_ONLY))
        metrics = classified.agg(F.count('*').alias('total'),
            F.count(F.when(F.size('rejection_reasons') == 0, 1)).alias('accepted')).first()
        accepted = metrics['accepted']
        rejected = total - accepted
        check(metrics['total'] == total, 'Classification changed row count')
        check(accepted > 0, 'No accepted rows; refusing to replace outputs')
        silver = classified.filter(F.size('rejection_reasons') == 0).drop(
            'rejection_reasons', 'payload_variants', 'duplicate_rank', 'original_event')
        quarantine = classified.filter(F.size('rejection_reasons') > 0)
        print(f'Accepted: {accepted}; quarantine: {rejected}', flush=True)
        quarantine.select(F.explode('rejection_reasons').alias('reason')).groupBy('reason').count().show(truncate=False)
        write_delta(spark, silver, SILVER)
        write_delta(spark, quarantine, QUARANTINE)
        print('BRONZE TO SILVER COMPLETED', flush=True)
    finally:
        if classified is not None:
            classified.unpersist()
        if bronze is not None:
            bronze.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
