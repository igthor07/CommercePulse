#!/usr/bin/env bash
# CommercePulse Phase 5. Execute from the project root in its activated virtualenv.
set -Eeuo pipefail
trap 'echo "Phase 5 stopped at shell line $LINENO. Inspect the error; do not delete source data or checkpoints." >&2' ERR
[[ -d .git && -d datasets/raw/FreeEcommerceTwin14M && -f config/festival_calendar.csv ]] || { echo 'Run from CommercePulse root after Phase 4, with the original dataset present.' >&2; exit 1; }
[[ -n ${VIRTUAL_ENV:-} ]] || { echo 'Activate commercepulse-venv first.' >&2; exit 1; }
python -c 'import pyspark, delta; from importlib.metadata import version; assert pyspark.__version__ == "3.5.9" and version("delta-spark") == "3.2.1"'
for n in customers orders products order_items sessions returns support_tickets; do
  [[ -e "datasets/raw/FreeEcommerceTwin14M/$n.parquet" ]] || { echo "Missing $n.parquet" >&2; exit 1; }
done
export PYSPARK_SUBMIT_ARGS="${PYSPARK_SUBMIT_ARGS:---driver-memory 3g --conf spark.sql.inMemoryColumnarStorage.batchSize=1000 pyspark-shell}"
# Staging prevents overwriting existing custom code.
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
mkdir -p "$stage/config" "$stage/spark/batch"
cat > "$stage/config/ecommerce_etl.json" <<'CP5_JSON'
{
  "analysis_start": "2024-01-01",
  "analysis_end": "2026-12-31",
  "expected_source_rows": {
    "customers": 1000000,
    "orders": 1075683,
    "products": 50000,
    "order_items": 4280732,
    "sessions": 7455296,
    "returns": 400293,
    "support_tickets": 66938
  },
  "expected_scoped_orders": 956777,
  "expected_delivered_orders": 901762,
  "money_scale": 2,
  "order_line_tolerance": "0.01"
}
CP5_JSON
cat > "$stage/spark/batch/ecommerce_to_gold.py" <<'CP5_PY'
"""Steps 139-146: validated joins, order-grain fact and analytical Delta tables."""
from pyspark import StorageLevel
from phase5_common import *


def sales(df, *keys):
    return df.groupBy(*keys).agg(
        F.count('*').alias('orders'), count_if(F.col('status')=='delivered').alias('delivered_orders'),
        F.countDistinct('customer_id').alias('ordering_customers'),
        F.sum('gross_delivered_sales').alias('gross_delivered_sales'),
        F.sum('delivered_refunds').alias('delivered_refunds'),
        F.sum('net_delivered_sales').alias('net_delivered_sales'),
        F.round(F.avg(F.when(F.col('status')=='delivered', F.col('order_total'))),2).alias('delivered_aov'))


def main():
    spark = start_spark('CommercePulse-Phase5-Gold')
    cached = []
    def disk(df):
        df = df.persist(StorageLevel.DISK_ONLY)
        cached.append(df)
        return df
    def save(df, name):
        write(spark, df, GOLD, name)
    try:
        c,o,p,i,s,r,t = (read(spark,SILVER,n) for n in EXPECTED)
        orders = disk(scope(o,'order_day').select('order_id','customer_id','session_id','order_day','status','item_count','order_total','payment_method'))
        check(orders.count() == CFG['expected_scoped_orders'], 'Unexpected order cohort size')
        check(orders.filter(F.col('status')=='delivered').count() == CFG['expected_delivered_orders'], 'Unexpected delivered count')
        check(orders.filter(blank('customer_id')|blank('session_id')|blank('status')|F.col('order_total').isNull()|F.col('item_count').isNull()|(F.col('order_total')<=0)|(F.col('item_count')<=0)).limit(1).count()==0,'Invalid order fields')
        for a,b,k,label in [(orders,c,['customer_id'],'orders/customers'),(orders,s,['session_id'],'orders/sessions'),
                            (i,o,['order_id'],'items/orders'),(i,p,['product_id'],'items/products'),
                            (r,o,['order_id'],'returns/orders'),(r,i,['order_item_id'],'returns/items'),
                            (r,p,['product_id'],'returns/products'),(t,o,['order_id'],'tickets/orders')]:
            anti(a,b,k,label)
        # Include original date columns in Silver; chronological validation at the analytical grain.
        for df, label in [(orders.join(c.select('customer_id','signup_day'),'customer_id').filter(F.col('order_day')<F.col('signup_day')),'order before signup'),
                          (orders.join(s.select('session_id','session_day'),'session_id').filter(F.col('order_day')<F.col('session_day')),'order before session')]:
            check(df.limit(1).count()==0,label)
        # Order-level aggregation FIRST prevents fan-out when joining multiple child tables.
        items = disk(i.select('order_item_id','order_id','product_id','quantity','line_total').join(orders.select('order_id'),'order_id','left_semi'))
        check(items.filter(F.col('quantity').isNull()|(F.col('quantity')<=0)|F.col('line_total').isNull()|(F.col('line_total')<0)).limit(1).count()==0,'Invalid scoped item quantity/amount')
        item_totals = items.groupBy('order_id').agg(F.count('*').alias('line_count'), F.sum('quantity').alias('units'),F.sum('line_total').alias('line_sales'))
        check(orders.join(item_totals,'order_id','left').filter(F.col('line_count').isNull()|(F.col('line_count')!=F.col('item_count'))|(F.abs(F.col('order_total')-F.col('line_sales'))>TOL)).limit(1).count()==0,'Order/item reconciliation failed')
        ret = disk(r.select('return_id','order_id','order_item_id','product_id','return_day','reason','refund_amount').join(orders.select('order_id','order_day','status'),'order_id'))
        tickets = disk(t.select('ticket_id','order_id','created_day','category','status','resolution_days').join(orders.select('order_id','order_day'),'order_id'))
        check(ret.filter(F.col('refund_amount').isNull()|(F.col('refund_amount')<0)|(F.col('return_day')<F.col('order_day'))).limit(1).count()==0,'Invalid scoped refund or return date')
        check(tickets.filter(F.col('created_day')<F.col('order_day')).limit(1).count()==0,'Ticket before order')
        # The return's item and order/product must refer to the same source line.
        anti(ret,i,['order_item_id','order_id','product_id'],'return line identity')
        refund_by_order = ret.groupBy('order_id').agg(F.count('*').alias('return_records'),F.sum('refund_amount').alias('all_refunds'))
        ticket_by_order = tickets.groupBy('order_id').agg(F.count('*').alias('ticket_records'))
        bounds = orders.agg(F.min('order_day').alias('lo'),F.max('order_day').alias('hi')).first()
        dates, windows = festival_days(spark,bounds.lo,bounds.hi)
        fact = (orders.join(c.select('customer_id','region','segment'),'customer_id')
            .join(s.select('session_id','device','channel'),'session_id')
            .join(item_totals,'order_id').join(refund_by_order,'order_id','left').join(ticket_by_order,'order_id','left')
            .join(F.broadcast(dates),'order_day','left')
            .fillna({'return_records':0,'ticket_records':0})
            .withColumn('all_refunds',F.coalesce('all_refunds',F.lit(ZERO)))
            .withColumn('gross_delivered_sales',F.when(F.col('status')=='delivered',F.col('order_total')).otherwise(F.lit(ZERO)))
            .withColumn('delivered_refunds',F.when(F.col('status')=='delivered',F.col('all_refunds')).otherwise(F.lit(ZERO)))
            .withColumn('net_delivered_sales',F.col('gross_delivered_sales')-F.col('delivered_refunds'))
            .withColumn('year',F.year('order_day')).withColumn('month',F.month('order_day'))
            .withColumn('period_type',F.when(F.col('festival').isNotNull(),'Festive').otherwise('Non-Festive')))
        key_check(fact,['order_id'],'order fact',CFG['expected_scoped_orders'])
        save(fact,'order_fact')
        # Reload the materialized fact instead of re-running the large join for each KPI.
        fact = disk(read(spark,GOLD,'order_fact'))
        save(sales(fact),'sales_kpis')
        save(sales(fact,'year','month'),'monthly_sales')
        save(sales(fact,'region'),'regional_sales')
        save(sales(fact,'segment'),'segment_sales')
        save(sales(fact,'status'),'order_status')
        save(sales(fact.filter(F.col('festival').isNotNull()),'festival','festival_year','festival_date'),'festival_sales')
        # Match calendar cutoff across years to avoid comparing partial 2026 to full years.
        cutoff = min(row['last_md'] for row in fact.groupBy('year').agg(F.max(F.date_format('order_day','MM-dd')).alias('last_md')).collect())
        save(sales(fact.filter(F.date_format('order_day','MM-dd')<=cutoff),'year').withColumn('through_month_day',F.lit(cutoff)),'matched_ytd_sales')
        # Product sales at line grain, no customer/ticket/refund join here.
        lines = items.join(orders.select('order_id','status'),'order_id').join(p.select('product_id','category'),'product_id')
        save(lines.groupBy('category').agg(F.count('*').alias('order_lines'),F.sum('quantity').alias('ordered_units'),
             F.sum(F.when(F.col('status')=='delivered',F.col('quantity')).otherwise(0)).alias('delivered_units'),
             F.sum(F.when(F.col('status')=='delivered',F.col('line_total')).otherwise(F.lit(ZERO))).alias('gross_delivered_line_sales')),'category_sales')
        save(ret.groupBy('status','reason').agg(F.count('*').alias('return_records'),F.sum('refund_amount').alias('refund_amount')),'refunds_by_reason')
        done = F.col('status').isin('closed','resolved') & (F.col('resolution_days')>=0)
        save(tickets.groupBy('category','status').agg(F.count('*').alias('ticket_records'),count_if(done).alias('completed_tickets'),
             F.round(F.avg(F.when(done,F.col('resolution_days'))),2).alias('avg_completed_resolution_days')),'support_summary')
        scoped_sessions = scope(s,'session_day').select('device','channel','converted')
        save(scoped_sessions.groupBy('device','channel').agg(F.count('*').alias('sessions'),F.count('converted').alias('known_flags'),
             count_if(F.col('converted')==True).alias('converted_sessions')).withColumn('conversion_rate_pct',F.when(F.col('known_flags')>0,F.round(F.col('converted_sessions')*100/F.col('known_flags'),2))),'session_conversion')
        print('RELATIONAL GOLD COMPLETED', flush=True)
    finally:
        for df in reversed(cached):
            df.unpersist()
        spark.stop()

if __name__=='__main__':
    main()
CP5_PY
cat > "$stage/spark/batch/ecommerce_to_silver.py" <<'CP5_PY'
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
CP5_PY
cat > "$stage/spark/batch/phase5_common.py" <<'CP5_PY'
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
REPORT = ROOT / 'documentation/batch/Phase_5_Batch_ETL_Report.md'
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
CP5_PY
cat > "$stage/spark/batch/validate_phase5.py" <<'CP5_PY'
"""Steps 147-150: independently reconcile stored Delta outputs and write report."""
from pyspark import StorageLevel
from phase5_common import *


def main():
    spark = start_spark('CommercePulse-Phase5-Validation')
    cached = []
    def disk(df):
        df = df.persist(StorageLevel.DISK_ONLY)
        cached.append(df)
        return df
    try:
        counts = {}
        for name, expected in EXPECTED.items():
            d = read(spark,SILVER,name)
            counts[name] = key_check(d,[KEYS[name]],'Silver '+name,expected)
            # Verify the exact source primary-key set, not merely row counts.
            anti(source(spark,name),d,[KEYS[name]],'raw/Silver '+name)
        o = disk(scope(read(spark,SILVER,'orders'),'order_day').select('order_id','customer_id','session_id','order_day','status','order_total','item_count'))
        d = o.filter(F.col('status')=='delivered')
        n, nd = o.count(), d.count()
        check(n==CFG['expected_scoped_orders'] and nd==CFG['expected_delivered_orders'],'Order cohort changed')
        r = read(spark,SILVER,'returns').join(o.select('order_id','status'),'order_id')
        t = read(spark,SILVER,'support_tickets').join(o.select('order_id'),'order_id')
        i = read(spark,SILVER,'order_items').join(o.select('order_id','status'),'order_id')
        s = scope(read(spark,SILVER,'sessions'),'session_day')
        gross = sum_value(d,'order_total')
        refunds = sum_value(r.filter(F.col('status')=='delivered'),'refund_amount')
        net = gross-refunds
        fact = disk(read(spark,GOLD,'order_fact'))
        key_check(fact,['order_id'],'Gold order fact',n)
        check(o.exceptAll(fact.select(*o.columns)).limit(1).count()==0,'Order fact differs from scoped order source')
        def totals(df, label, orders, delivered, g, ref):
            row = df.agg(F.sum('orders').alias('orders'),F.sum('delivered_orders').alias('delivered'),
                F.sum('gross_delivered_sales').alias('gross'),F.sum('delivered_refunds').alias('refunds'),F.sum('net_delivered_sales').alias('net')).first()
            check((row.orders,row.delivered,row.gross,row.refunds,row.net)==(orders,delivered,g,ref,g-ref),f'{label} totals mismatch: {row}')
        f = fact.agg(F.sum('gross_delivered_sales').alias('gross'),F.sum('delivered_refunds').alias('refunds'),F.sum('net_delivered_sales').alias('net')).first()
        check((f.gross,f.refunds,f.net)==(gross,refunds,net),'Fact monetary totals mismatch')
        specs = {'sales_kpis':[], 'monthly_sales':['year','month'], 'regional_sales':['region'], 'segment_sales':['segment'],
                 'order_status':['status'], 'festival_sales':['festival','festival_year','festival_date'], 'matched_ytd_sales':['year'],
                 'category_sales':['category'], 'refunds_by_reason':['status','reason'], 'support_summary':['category','status'], 'session_conversion':['device','channel']}
        gold_counts = {'order_fact':n}
        for name, keys in specs.items():
            g = read(spark,GOLD,name)
            nr = g.count()
            check(nr>0,f'Empty Gold table: {name}')
            if keys:
                check(g.select(*keys).distinct().count()==nr,f'Duplicate Gold grain: {name}')
            else:
                check(nr==1,'KPI must contain one row')
            gold_counts[name] = nr
            if name in ('sales_kpis','monthly_sales','regional_sales','segment_sales','order_status'):
                totals(g,name,n,nd,gross,refunds)
        # Festival and matched-YTD comparisons come from scoped Silver orders.
        bounds = o.agg(F.min('order_day').alias('lo'),F.max('order_day').alias('hi')).first()
        days, windows = festival_days(spark,bounds.lo,bounds.hi)
        fest = o.join(F.broadcast(days.select('order_day')),'order_day','left_semi')
        fd = fest.filter(F.col('status')=='delivered')
        fr = r.join(fd.select('order_id'),'order_id','left_semi')
        fg, fre = sum_value(fd,'order_total'),sum_value(fr,'refund_amount')
        totals(read(spark,GOLD,'festival_sales'),'festival',fest.count(),fd.count(),fg,fre)
        cutoff = min(x.last_md for x in o.groupBy(F.year('order_day')).agg(F.max(F.date_format('order_day','MM-dd')).alias('last_md')).collect())
        y = o.filter(F.date_format('order_day','MM-dd')<=cutoff)
        yd = y.filter(F.col('status')=='delivered')
        yr = r.join(yd.select('order_id'),'order_id','left_semi')
        totals(read(spark,GOLD,'matched_ytd_sales'),'matched YTD',y.count(),yd.count(),sum_value(yd,'order_total'),sum_value(yr,'refund_amount'))
        cat = read(spark,GOLD,'category_sales')
        check(sum_value(cat,'order_lines')==i.count() and sum_value(cat,'ordered_units')==sum_value(i,'quantity'),'Category lines/units mismatch')
        check(sum_value(cat,'gross_delivered_line_sales')==sum_value(i.filter(F.col('status')=='delivered'),'line_total'),'Category amount mismatch')
        rr = read(spark,GOLD,'refunds_by_reason')
        check(sum_value(rr,'return_records')==r.count() and sum_value(rr,'refund_amount')==sum_value(r,'refund_amount'),'Refund totals mismatch')
        ts = read(spark,GOLD,'support_summary')
        completed = t.filter(F.col('status').isin('closed','resolved')&(F.col('resolution_days')>=0)).count()
        check(sum_value(ts,'ticket_records')==t.count() and sum_value(ts,'completed_tickets')==completed,'Support totals mismatch')
        sc = read(spark,GOLD,'session_conversion')
        session_stats = s.agg(F.count('*').alias('n'),F.count('converted').alias('known'),count_if(F.col('converted')==True).alias('yes')).first()
        check((sum_value(sc,'sessions'),sum_value(sc,'known_flags'),sum_value(sc,'converted_sessions'))==(session_stats.n,session_stats.known,session_stats.yes),'Session conversion totals mismatch')
        lines = ['# CommercePulse — Phase 5 Relational Batch ETL','',
                 '## Actual validated results','', '| Metric | Actual |','|---|---:|',
                 f'| Source/Silver rows across seven tables | {sum(counts.values()):,} |',f'| Scoped orders | {n:,} |',f'| Delivered orders | {nd:,} |',
                 f'| Gross delivered sales | {gross:,.2f} |',f'| Refunds linked to delivered orders | {refunds:,.2f} |',f'| Net delivered sales | {net:,.2f} |',
                 f'| Observed order dates | {bounds.lo} to {bounds.hi} |',f'| Covered festival windows | {len(windows)} |',f'| Festive gross delivered sales | {fg:,.2f} |',
                 f'| Festive share of gross delivered sales | {fg/gross*100:.2f}% |',f'| Comparable YTD through | {cutoff} |',f'| Scoped return records | {r.count():,} |',f'| Scoped tickets | {t.count():,} |',f'| Completed tickets | {completed:,} |',
                 f'| Scoped sessions | {session_stats.n:,} |', '| Validation | PASS |','', '## Silver Delta tables','', '| Table | Rows |','|---|---:|']
        lines += [f'| {k} | {v:,} |' for k,v in counts.items()]
        lines += ['', '## Gold Delta tables','', '| Table | Rows |','|---|---:|']+[f'| {k} | {v:,} |' for k,v in gold_counts.items()]
        lines += ['', '## Implementation and limitations','',
                  '- Seven full-history Silver snapshots; Gold order cohort 2024–2026, child returns/tickets linked to that order cohort without filtering their own dates.',
                  '- Existing Phase 4 web-event outputs, raw datasets and Kafka checkpoints are not modified. The two synthetic datasets are never joined.',
                  '- Source counts, primary keys, selected foreign keys and order/line checks are enforced. Critical invalid data stops the job rather than silently dropping records. Optional values remain; no relational quarantine table is created.',
                  '- Currency unknown. Amounts normalized to decimal(20,2), original values retained in Silver. Order totals and line sums may differ by up to 0.01 per order. Net delivered sales are not profit or accounting revenue.',
                  '- Order-grain fact joins aggregated refunds/items/tickets before enrichment to avoid fan-out. Category sales use line totals separately.',
                  '- Session conversion uses source flags with known flags as denominator. It is not inferred from the independent web-event dataset.',
                  '- Festival dates reuse Phase 4 calendar. Only fully bounded inclusive +/-7-day windows; coverage is based on min/max order dates, not proof of complete observation or causation.',
                  '- UTC processing convention; source timezone is not established. Partial 2026 requires matched YTD comparisons.',
                  '- Local[2], 3 GB default JVM heap, disk persistence and 32 shuffle partitions; snapshots overwrite per-table transactionally, not atomically across all outputs.',
                  '- Validation covers key sets, selected source fields, relationships and aggregate reconciliations, not every derived field or every possible data quality issue.',
                  '- Git commit/push and deployment must be verified separately.','']
        REPORT.parent.mkdir(parents=True,exist_ok=True)
        tmp = REPORT.with_suffix('.tmp')
        tmp.write_text('\n'.join(lines),encoding='utf-8')
        tmp.replace(REPORT)
        print(f'ORDERS={n} DELIVERED={nd} GROSS={gross} REFUNDS={refunds} NET={net}',flush=True)
        print('Silver tables:',len(counts),'Gold tables:',len(gold_counts),flush=True)
        print('Report:',REPORT,flush=True)
        print('PHASE 5 VALIDATION PASSED',flush=True)
    finally:
        for df in reversed(cached):
            df.unpersist()
        spark.stop()

if __name__=='__main__':
    main()
CP5_PY

for f in config/ecommerce_etl.json spark/batch/phase5_common.py spark/batch/ecommerce_to_silver.py spark/batch/ecommerce_to_gold.py spark/batch/validate_phase5.py; do
  if [[ -e "$f" ]] && ! cmp -s "$stage/$f" "$f"; then
    echo "Refusing to overwrite changed file: $f" >&2; exit 1
  fi
done
for f in config/ecommerce_etl.json spark/batch/phase5_common.py spark/batch/ecommerce_to_silver.py spark/batch/ecommerce_to_gold.py spark/batch/validate_phase5.py; do
  mkdir -p "$(dirname "$f")"
  [[ -e "$f" ]] || cp "$stage/$f" "$f"
  echo "Ready: $f"
done
python -m py_compile spark/batch/phase5_common.py spark/batch/ecommerce_to_silver.py spark/batch/ecommerce_to_gold.py spark/batch/validate_phase5.py
# Require sufficient local free space for shuffle and disk persistence (conservative preflight).
free -h
df -h . /tmp
python - <<'CP5_DISK'
import shutil
from pathlib import Path
for path in (Path('.'), Path('/tmp')):
    free = shutil.disk_usage(path).free
    if free < 5 * 1024**3:
        raise SystemExit(f'At least 5 GiB free space required at {path}; free space before retrying.')
CP5_DISK
if [[ ${1:-} == --install-only ]]; then echo 'Phase 5 code installed; no ETL executed.'; exit 0; fi
echo '=== Steps 134-138: Relational Silver ==='
python -u spark/batch/ecommerce_to_silver.py
echo '=== Steps 139-146: Relational Gold ==='
python -u spark/batch/ecommerce_to_gold.py
echo '=== Steps 147-150: Validation and report ==='
python -u spark/batch/validate_phase5.py
echo 'Review the report and git status before staging or pushing. No Git changes were committed automatically.'
