"""Read version-pinned Delta Gold tables, publish isolated Parquet snapshots and generate Hive DDL."""
import json
import re
import sys
from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
EXPORT = ROOT / 'datasets/hive_exports'
WEB = ['daily_engagement', 'daily_device', 'daily_event_type', 'session_summary', 'festive_engagement']
EC = ['order_fact', 'sales_kpis', 'monthly_sales', 'regional_sales', 'segment_sales', 'order_status', 'festival_sales', 'matched_ytd_sales', 'category_sales', 'refunds_by_reason', 'support_summary', 'session_conversion']
SALES = ['orders', 'delivered_orders', 'gross_delivered_sales', 'delivered_refunds', 'net_delivered_sales']
BASELINE_ROWS = dict(zip(WEB + EC, [943,2829,9430,1010000,7,956777,1,32,6,4,4,7,3,6,24,24,15]))


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def ident(name):
    check(bool(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', name)), f'Unsupported identifier: {name}')
    return '`' + name + '`'


def metric_spec(domain, name):
    if domain == 'web':
        return ['total_events', 'purchase_events']
    if name == 'order_fact':
        return ['gross_delivered_sales', 'delivered_refunds', 'net_delivered_sales']
    if name in ['sales_kpis', 'monthly_sales', 'regional_sales', 'segment_sales', 'order_status', 'festival_sales', 'matched_ytd_sales']:
        return SALES
    return {'category_sales': ['order_lines','ordered_units','delivered_units','gross_delivered_line_sales'],
            'refunds_by_reason': ['return_records','refund_amount'],
            'support_summary': ['ticket_records','completed_tickets'],
            'session_conversion': ['sessions','known_flags','converted_sessions']}[name]


def metrics(df, cols):
    check(set(cols).issubset(df.columns), f'Missing metric columns: {cols}')
    row = df.agg(F.count('*').alias('row_count'), *[F.sum(c).alias(c) for c in cols]).first()
    return {k: None if v is None else str(v) for k, v in row.asDict().items()}


def hive_type(dt):
    text = dt.simpleString()
    check(bool(re.fullmatch(r'(string|boolean|tinyint|smallint|int|bigint|float|double|date|timestamp|binary|decimal\(\d+,\d+\))', text)), f'Unsupported Hive column type: {text}')
    return text


def main():
    EXPORT.mkdir(parents=True, exist_ok=True)
    run = 'r' + datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S') + '_' + uuid4().hex[:8]
    target = EXPORT / run
    target.mkdir()
    dbs = {d: f'commercepulse_{d}_{run}' for d in ['web','ecommerce']}
    builder = (SparkSession.builder.appName('CommercePulse-Phase6-Export').master('local[2]')
        .config('spark.sql.shuffle.partitions','32')
        .config('spark.sql.session.timeZone','UTC')
        .config('spark.sql.parquet.outputTimestampType','INT96')
        .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog'))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    manifest = {'run':run,'databases':dbs,'tables':[],'spark_version':spark.version}
    ddl = [f'CREATE DATABASE IF NOT EXISTS {ident(db)};' for db in dbs.values()]
    validate = ['SET hive.execution.engine=mr;', 'SET mapreduce.framework.name=local;', 'SET hive.compute.query.using.stats=false;']
    try:
        # Capture all versions before export; each table is pinned independently.
        plan = []
        for domain, names in [('web',WEB),('ecommerce',EC)]:
            for name in names:
                base = ROOT / 'datasets/gold'
                if domain == 'ecommerce': base = base / 'ecommerce'
                src = base / name
                check((src/'_delta_log').is_dir(), f'Missing Delta table: {src}')
                version = int(DeltaTable.forPath(spark,str(src)).history(1).select('version').first()[0])
                plan.append((domain,name,src,version))
        for domain,name,src,version in plan:
            print(f'Export {domain}.{name} Delta version {version}', flush=True)
            df = spark.read.format('delta').option('versionAsOf',version).load(str(src))
            cols = metric_spec(domain,name)
            expected = metrics(df,cols)
            partitions = ['year','month'] if name == 'order_fact' else []
            dest = target / domain / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            writer = df.write.mode('errorifexists').option('compression','snappy')
            part_values = []
            if partitions:
                part_values = sorted(tuple(r[c] for c in partitions) for r in df.select(*partitions).distinct().collect())
                check(all(all(isinstance(v,int) for v in p) for p in part_values), 'Unexpected null/non-integer partitions')
                writer = writer.partitionBy(*partitions)
            writer.parquet(str(dest))
            actual = metrics(spark.read.parquet(str(dest)),cols)
            check(actual == expected, f'Export metrics mismatch for {name}: {actual} vs {expected}')
            fields = {f.name:hive_type(f.dataType) for f in df.schema.fields}
            table = f'{ident(dbs[domain])}.{ident(name)}'
            location = f'file:///exports/{run}/{domain}/{name}'
            body = ',\n  '.join(f'{ident(c)} {t}' for c,t in fields.items() if c not in partitions)
            part_ddl = '' if not partitions else '\nPARTITIONED BY ('+', '.join(f'{ident(c)} {fields[c]}' for c in partitions)+')'
            ddl.append(f"CREATE EXTERNAL TABLE {table} (\n  {body}\n){part_ddl}\nSTORED AS PARQUET\nLOCATION '{location}'\nTBLPROPERTIES ('external.table.purge'='false');")
            for p in part_values:
                spec = ', '.join(f'{ident(c)}={v}' for c,v in zip(partitions,p))
                sub = '/'.join(f'{c}={v}' for c,v in zip(partitions,p))
                ddl.append(f"ALTER TABLE {table} ADD IF NOT EXISTS PARTITION ({spec}) LOCATION '{location}/{sub}';")
            label = domain+'.'+name
            # CSV2 rows carry a unique label. SUMs are checked against version-pinned Delta.
            exprs = ['COUNT(*)'] + [f'SUM({ident(c)})' for c in cols]
            validate.append(f"SELECT '{label}', "+', '.join(exprs)+f' FROM {table};')
            manifest['tables'].append({'domain':domain,'name':name,'version':version,'source':str(src.relative_to(ROOT)),
                'location':location,'metrics':expected,'metric_order':['row_count']+cols,
                'columns':fields,'partitions':['/'.join(f'{c}={v}' for c,v in zip(partitions,p)) for p in part_values],
                'phase4_5_baseline_rows':BASELINE_ROWS[name]})
            print(f'  Parquet readback passed: {expected["row_count"]} rows',flush=True)
        (target/'register.sql').write_text('\n\n'.join(ddl)+'\n')
        (target/'validate.sql').write_text('\n'.join(validate)+'\n')
        e,w = dbs['ecommerce'],dbs['web']
        (target/'analytics.sql').write_text(f'''-- Independent datasets: never join web IDs to relational IDs.
SELECT * FROM {e}.sales_kpis;
SELECT `year`, through_month_day, delivered_orders, gross_delivered_sales FROM {e}.matched_ytd_sales ORDER BY `year`;
SELECT region, delivered_orders, net_delivered_sales FROM {e}.regional_sales ORDER BY net_delivered_sales DESC;
SELECT festival, festival_year, gross_delivered_sales FROM {e}.festival_sales ORDER BY festival_year, festival;
SELECT device, channel, sessions, conversion_rate_pct FROM {e}.session_conversion ORDER BY device, channel;
SELECT event_date, total_events, purchase_events FROM {w}.daily_engagement ORDER BY event_date LIMIT 10;
-- Partition-pruned order query (year/month are Hive partition columns).
SELECT order_id, order_day, order_total FROM {e}.order_fact WHERE `year`=2024 AND `month`=1 LIMIT 5;
''')
        (target/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
        # A pointer to an exported, not yet validated run. Never overwrite the last validated pointer here.
        (EXPORT/'pending_run.txt').write_text(run+'\n')
        print('HIVE EXPORT COMPLETED:',run,flush=True)
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
