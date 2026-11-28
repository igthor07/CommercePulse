"""Steps 134-138: schema verification and full relational Silver snapshots."""
from phase5_common import *


def main():
    spark = start_spark('CommercePulse-Phase5-Silver')
    try:
        for name, expected in EXPECTED.items():
            print('\n=== Silver:', name, '===', flush=True)
            raw = source(spark, name)
            check(set(COLS[name].split()).issubset(raw.columns), f'{name}: missing required fields')
            raw.printSchema()
            key = KEYS[name]
            metrics = raw.agg(F.count('*').alias('n'), F.countDistinct(key).alias('unique'),
                              count_if(blank(key)).alias('blank_keys')).first()
            check(metrics.n == expected and metrics.unique == expected and metrics.blank_keys == 0,
                  f'{name}: source count/key validation failed: {metrics}')
            df = raw
            tests = []
            if name in DATES:
                original, derived = DATES[name]
                df = df.withColumn(derived,F.expr(f'try_cast(`{original}` as date)'))
                # Product launch date may be absent; other business dates are required.
                bad = F.col(derived).isNull()
                if name == 'products':
                    bad = bad & F.col(original).isNotNull()
                tests.append(count_if(bad).alias('invalid_date'))
            for col in MONEY.get(name, []):
                # Preserve raw value for audit; normalize analytical amounts to cents.
                df = df.withColumn(col+'_raw',F.col(col)).withColumn(col,F.expr(f'try_cast(`{col}` as decimal(20,2))'))
                tests.append(count_if(F.col(col+'_raw').isNotNull() & F.col(col).isNull()).alias('invalid_'+col))
            for col in CATEGORIES.get(name, []):
                df = df.withColumn(col+'_raw',F.col(col)).withColumn(col,F.lower(F.trim(F.col(col))))
            if name == 'sessions':
                df = df.withColumn('converted_raw',F.col('converted')).withColumn('converted',F.expr('try_cast(converted as boolean)'))
                tests.append(count_if(F.col('converted_raw').isNotNull() & F.col('converted').isNull()).alias('invalid_conversion'))
            if tests:
                invalid = df.agg(*tests).first().asDict()
                check(all(v == 0 for v in invalid.values()), f'{name}: invalid source values: {invalid}')
            # IDs are not normalized or re-generated. Optional fields are retained.
            write(spark, df, SILVER, name)
            print('Source records verified:', metrics.n, flush=True)
        print('RELATIONAL SILVER COMPLETED', flush=True)
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
