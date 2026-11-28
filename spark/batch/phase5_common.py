"""Shared settings for Phase 5; never write to Phase 4 or source paths."""
import csv
import json
import os
from datetime import date, timedelta
from pathlib import Path
from decimal import Decimal
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / 'datasets/raw/FreeEcommerceTwin14M'
SILVER = ROOT / 'datasets/silver/ecommerce'
GOLD = ROOT / 'datasets/gold/ecommerce'
REPORT = Path(os.environ.get(
    'CP_PHASE5_REPORT',
    str(ROOT / 'documentation/batch/Phase_5_Batch_ETL_Report.md')
))
CFG = json.loads((ROOT / 'config/ecommerce_etl.json').read_text())
EXPECTED = CFG['expected_source_rows']
KEYS = dict(customers='customer_id', orders='order_id', products='product_id',
            order_items='order_item_id', sessions='session_id', returns='return_id',
            support_tickets='ticket_id')
COLS = {
    'customers': 'customer_id signup_date region segment lifetime_orders lifetime_spend email_domain',
    'orders': 'order_id customer_id session_id order_date status item_count order_total payment_method',
    'products': 'product_id category subcategory price cost brand launch_date avg_rating',
    'order_items': 'order_item_id order_id product_id quantity unit_price line_total',
    'sessions': 'session_id customer_id session_start device channel pages_viewed converted',
    'returns': 'return_id order_id order_item_id product_id return_date reason refund_amount',
    'support_tickets': 'ticket_id customer_id order_id created_date category priority status resolution_days'
}
DATES = {'customers': ('signup_date','signup_day'), 'orders': ('order_date','order_day'),
         'products': ('launch_date','launch_day'), 'sessions': ('session_start','session_day'),
         'returns': ('return_date','return_day'), 'support_tickets': ('created_date','created_day')}
MONEY = {'customers':['lifetime_spend'], 'orders':['order_total'], 'products':['price','cost'],
         'order_items':['unit_price','line_total'], 'returns':['refund_amount']}
CATEGORIES = {'orders':['status','payment_method'], 'sessions':['device','channel'],
              'support_tickets':['status','priority']}
ZERO = Decimal('0.00')
TOL = Decimal(CFG['order_line_tolerance'])

def check(ok, message):
    if not ok:
        raise RuntimeError(message)

def start_spark(name):
    # Must set driver memory before launching JVM; explicit shell overrides are allowed.
    os.environ.setdefault('PYSPARK_SUBMIT_ARGS', '--driver-memory 3g --conf spark.sql.inMemoryColumnarStorage.batchSize=1000 pyspark-shell')
    builder = (SparkSession.builder.appName(name).master('local[2]')
        .config('spark.sql.shuffle.partitions','32')
        .config('spark.sql.session.timeZone','UTC')
        .config('spark.sql.ansi.enabled','true')
        .config('spark.sql.autoBroadcastJoinThreshold','-1')
        .config('spark.sql.adaptive.autoBroadcastJoinThreshold','-1')
        .config('spark.databricks.delta.snapshotPartitions','2')
        .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog'))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    print('Spark', spark.version, '| JVM max heap MiB:', spark._jvm.java.lang.Runtime.getRuntime().maxMemory() // 1048576, flush=True)
    return spark

def read(spark, base, name):
    return spark.read.format('delta').load(str(base / name))

def source(spark, name):
    return spark.read.parquet(str(RAW / (name + '.parquet')))

def write(spark, df, base, name):
    p = base / name
    check(base in (SILVER, GOLD) and p.parent == base and p.resolve() == p.absolute(), f'Unsafe output {p}')
    if p.exists():
        check(p.is_dir(), f'Not a directory: {p}')
        check(not any(p.iterdir()) or DeltaTable.isDeltaTable(spark, str(p)), f'Non-Delta output exists: {p}')
    df.write.format('delta').mode('overwrite').option('overwriteSchema','true').save(str(p))
    print('Saved:', p.relative_to(ROOT), flush=True)

def count_if(cond):
    return F.count(F.when(cond,1))

def blank(c):
    return F.col(c).isNull() | (F.trim(F.col(c).cast('string')) == '')

def key_check(df, keys, label, expected=None):
    row = df.agg(F.count('*').alias('n'), F.countDistinct(*keys).alias('unique')).first()
    check(row.n == row.unique, f'{label}: missing or duplicate key: {row}')
    # countDistinct excludes nulls; empty string is also invalid for source keys.
    if expected is not None:
        check(row.n == expected, f'{label}: expected {expected}, got {row.n}')
    return row.n

def scope(df, day):
    return df.filter(F.col(day).between(F.lit(CFG['analysis_start']).cast('date'), F.lit(CFG['analysis_end']).cast('date')))

def anti(a, b, keys, label):
    check(a.select(*keys).join(b.select(*keys),keys,'left_anti').limit(1).count() == 0, f'Unmatched relationship: {label}')
    print('FK passed:', label, flush=True)

def sum_value(df, col):
    return df.agg(F.sum(col)).first()[0] or ZERO

def festival_days(spark, lo, hi):
    # Reuse the project calendar from Phase 4, not a new external date assumption.
    with (ROOT/'config/festival_calendar.csv').open(newline='') as f:
        records = [(r['festival'], date.fromisoformat(r['festival_date'])) for r in csv.DictReader(f)]
    days = []
    windows = []
    for name, d in records:
        start, end = d-timedelta(days=7), d+timedelta(days=7)
        if start >= lo and end <= hi:
            windows.append((name,d,start,end))
            days += [(start+timedelta(days=i), name, d.year, d) for i in range(15)]
    check(len({r[0] for r in days}) == len(days), 'Overlapping festival windows')
    check(bool(days), 'No covered festival windows')
    return spark.createDataFrame(days, 'order_day date, festival string, festival_year int, festival_date date'), windows
