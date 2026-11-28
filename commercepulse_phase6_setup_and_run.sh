#!/usr/bin/env bash
# CommercePulse Phase 6: independent HiveServer2, version-pinned Gold snapshots, SQL reconciliation.
set -Eeuo pipefail
trap 'echo "Phase 6 stopped at line $LINENO. Inspect the error above. Do not delete Delta tables, Bronze files or checkpoints." >&2' ERR
[[ -d .git && -d datasets/gold/ecommerce && -d datasets/gold/daily_engagement ]] || { echo 'Run from CommercePulse root after Phase 5.' >&2; exit 1; }
[[ -n ${VIRTUAL_ENV:-} ]] || { echo 'Activate commercepulse-venv first.' >&2; exit 1; }
python -c 'import pyspark, delta; from importlib.metadata import version; assert pyspark.__version__=="3.5.9" and version("delta-spark")=="3.2.1"'
docker info >/dev/null || { echo 'Start Docker Desktop and enable WSL integration.' >&2; exit 1; }
docker compose version
if ! git ls-files --error-unmatch documentation/batch/Phase_5_Batch_ETL_Report.md >/dev/null 2>&1 || [[ -n $(git status --porcelain -- commercepulse_phase5_setup_and_run.sh config/ecommerce_etl.json spark/batch/phase5_common.py spark/batch/ecommerce_to_silver.py spark/batch/ecommerce_to_gold.py spark/batch/validate_phase5.py documentation/batch/) ]]; then
  echo 'WARNING: Phase 5 Git completion is not verified. Commit/push Phase 5 separately before committing Phase 6.' >&2
fi
export PYSPARK_SUBMIT_ARGS="${PYSPARK_SUBMIT_ARGS:---driver-memory 3g --conf spark.sql.inMemoryColumnarStorage.batchSize=1000 pyspark-shell}"
mkdir -p datasets/hive_exports logs/phase6
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
mkdir -p "$stage/hive" "$stage/docker" "$stage/config/hive"
cat > "$stage/docker/hive-compose.yml" <<'CP6_FILE'
name: commercepulse-hive
services:
  hive:
    image: apache/hive:4.0.0
    container_name: commercepulse-hive
    hostname: hive
    ports:
      - '127.0.0.1:10000:10000'
    environment:
      SERVICE_NAME: hiveserver2
      DB_DRIVER: derby
      HIVE_CUSTOM_CONF_DIR: /cp-hive-conf
      SERVICE_OPTS: '-Xmx2G'
    volumes:
      - hive-state:/opt/hive/data
      - ../config/hive:/cp-hive-conf:ro
      - ../datasets/hive_exports:/exports
volumes:
  hive-state:
CP6_FILE
cat > "$stage/config/hive/hive-site.xml" <<'CP6_FILE'
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property><name>javax.jdo.option.ConnectionURL</name><value>jdbc:derby:/opt/hive/data/metastore_db;create=true</value></property>
  <property><name>javax.jdo.option.ConnectionDriverName</name><value>org.apache.derby.jdbc.EmbeddedDriver</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>file:///opt/hive/data/warehouse</value></property>
  <property><name>hive.metastore.warehouse.external.dir</name><value>file:///opt/hive/data/warehouse_external</value></property>
  <property><name>hive.server2.enable.doAs</name><value>false</value></property>
  <property><name>hive.server2.authentication</name><value>NONE</value></property>
  <property><name>hive.server2.thrift.bind.host</name><value>0.0.0.0</value></property>
  <property><name>hive.server2.thrift.port</name><value>10000</value></property>
  <property><name>hive.execution.engine</name><value>mr</value></property>
  <property><name>mapreduce.framework.name</name><value>local</value></property>
  <property><name>hive.exec.submit.local.task.via.child</name><value>false</value></property>
  <property><name>hive.exec.scratchdir</name><value>/tmp/commercepulse-hive</value></property>
  <property><name>hive.stats.autogather</name><value>false</value></property>
  <property><name>hive.compute.query.using.stats</name><value>false</value></property>
</configuration>
CP6_FILE
cat > "$stage/hive/phase6_export.py" <<'CP6_FILE'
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
CP6_FILE
cat > "$stage/hive/phase6_validate.py" <<'CP6_FILE'
"""Run real Hive SQL through Beeline, reconcile results and publish a validated run pointer."""
import csv
import json
import re
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXPORT = ROOT / 'datasets/hive_exports'
COMPOSE = ['docker','compose','-f',str(ROOT/'docker/hive-compose.yml')]
BEELINE = ['docker','exec','commercepulse-hive','/opt/hive/bin/beeline','-u','jdbc:hive2://localhost:10000/default','-n','hive','--silent=true','--showHeader=false','--outputformat=csv2','--force=false']


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def execute(args, log, quiet=True):
    print('Hive:',log,flush=True)
    p = subprocess.run(BEELINE+args,cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding='utf-8',errors='replace')
    (LOG/(log+'.out')).write_text(p.stdout)
    (LOG/(log+'.err')).write_text(p.stderr)
    if p.returncode:
        print(p.stdout[-4000:],file=sys.stderr)
        print(p.stderr[-8000:],file=sys.stderr)
        raise RuntimeError(f'Beeline failed ({p.returncode}); inspect {LOG / (log+".err")}')
    if not quiet: print(p.stdout)
    return p.stdout


def as_num(value):
    if value is None or str(value).strip().lower() in ('null',''): return None
    return Decimal(str(value).strip())


def main():
    global LOG
    run = (EXPORT/'pending_run.txt').read_text().strip()
    check(bool(re.fullmatch(r'r\d{8}_\d{6}_[0-9a-f]{8}',run)), 'Invalid snapshot identifier')
    folder = EXPORT/run
    manifest = json.loads((folder/'manifest.json').read_text())
    check(manifest['run']==run,'Manifest mismatch')
    LOG = ROOT/'logs/phase6'/run
    LOG.mkdir(parents=True,exist_ok=True)
    dbs = manifest['databases']
    check(all(re.fullmatch(r'commercepulse_(web|ecommerce)_'+run,v) for v in dbs.values()),'Unexpected database names')
    # A run is registered exactly once. A fresh run uses a new namespace; no DROP commands.
    execute(['-f',f'/exports/{run}/register.sql'],'register')
    for domain,db in dbs.items():
        result = execute(['-e',f'SHOW TABLES IN `{db}`;'],'tables_'+domain)
        actual = {row[0].strip() for row in csv.reader(result.splitlines()) if len(row)==1 and row[0].strip()}
        expected = {t['name'] for t in manifest['tables'] if t['domain']==domain}
        check(actual==expected,f'Table inventory mismatch {domain}: {actual} vs {expected}')
    order = next(t for t in manifest['tables'] if t['name']=='order_fact')
    parts = execute(['-e',f'SHOW PARTITIONS `{dbs["ecommerce"]}`.`order_fact`;'],'partitions')
    actual_parts = {row[0].strip() for row in csv.reader(parts.splitlines()) if len(row)==1 and row[0].strip()}
    check(actual_parts==set(order['partitions']),f'Partition mismatch: {actual_parts} vs {order["partitions"]}')
    desc = execute(['-e',f'DESCRIBE FORMATTED `{dbs["ecommerce"]}`.`order_fact`;'],'order_fact_description')
    # Hadoop may render file:/// paths as file:/ or file:///. Compare canonical URI text.
    canonical = lambda text: re.sub(r'file:/+', 'file:/', text)
    check('EXTERNAL_TABLE' in desc and canonical(order['location']) in canonical(desc),'Expected an external table at the snapshot location')
    output = execute(['-f',f'/exports/{run}/validate.sql'],'validation')
    expected = {t['domain']+'.'+t['name']:t for t in manifest['tables']}
    seen = {}
    for row in csv.reader(output.splitlines()):
        if not row or row[0].strip() not in expected: continue
        label = row[0].strip()
        check(label not in seen,f'Duplicate validation row: {label}')
        spec = expected[label]
        keys = spec['metric_order']
        check(len(row)==len(keys)+1,f'Unexpected metric width: {row}')
        vals = dict(zip(keys,row[1:]))
        for k in keys:
            check(as_num(vals[k])==as_num(spec['metrics'][k]),f'{label}.{k}: Hive {vals[k]} != Delta {spec["metrics"][k]}')
        seen[label] = vals
        print('PASS',label,vals['row_count'],flush=True)
    check(set(seen)==set(expected),f'Missing Hive validation rows: {set(expected)-set(seen)}')
    # Reconcile independent Gold table families without joining their entity IDs.
    fact=seen['ecommerce.order_fact']; kpi=seen['ecommerce.sales_kpis']
    check(as_num(fact['row_count'])==as_num(kpi['orders']),'Fact/order KPI mismatch')
    for k in ['gross_delivered_sales','delivered_refunds','net_delivered_sales']:
        check(as_num(fact[k])==as_num(kpi[k]),'Fact/KPI mismatch '+k)
    check(as_num(kpi['gross_delivered_sales'])-as_num(kpi['delivered_refunds'])==as_num(kpi['net_delivered_sales']),'Net sales identity failed')
    for name in ['monthly_sales','regional_sales','segment_sales','order_status']:
        for k in ['orders','delivered_orders','gross_delivered_sales','delivered_refunds','net_delivered_sales']:
            check(as_num(seen['ecommerce.'+name][k])==as_num(kpi[k]),f'{name}: {k} mismatch')
    for name in ['daily_device','daily_event_type','session_summary']:
        for k in ['total_events','purchase_events']:
            check(as_num(seen['web.'+name][k])==as_num(seen['web.daily_engagement'][k]),f'{name}: {k} mismatch')
    execute(['-f',f'/exports/{run}/analytics.sql'],'analytics',quiet=False)
    report = ['# CommercePulse — Phase 6 Apache Hive Integration','',
        '## Actual execution results','',f'- Validated snapshot: `{run}`',
        '- Hive: Apache Hive 4.0.0 Docker image; standalone HiveServer2 + embedded Derby metastore.',
        '- Hive execution: local MapReduce (deprecated engine, used for this single-machine lab).',
        f'- E-commerce database: `{dbs["ecommerce"]}`',f'- Web database: `{dbs["web"]}`',
        f'- External Parquet tables validated: {len(seen)}',f'- Order fact year/month partitions validated: {len(actual_parts)}',
        '- Delta versions pinned before export; no original Delta files modified.',
        '- Delta → Parquet readback → Hive row counts and selected sums: PASS.',
        '- Hive external table location/type, partition inventory and table inventories: PASS.',
        '- Fact and sales KPI reconciliation; full-scope sales aggregate reconciliation: PASS.',
        '- Web daily, device, event-type and observed-session totals reconciliation: PASS.',
        '- Sample analytical SQL executed through Beeline: PASS.','',
        '## Table reconciliation','', '| Database family | Table | Delta version | Hive rows | Phase 4/5 reference rows | Result |','|---|---|---:|---:|---:|---|']
    for t in manifest['tables']:
        label=t['domain']+'.'+t['name']; n=int(seen[label]['row_count'])
        report.append(f'| {t["domain"]} | {t["name"]} | {t["version"]} | {n:,} | {t["phase4_5_baseline_rows"]:,} | PASS |')
    report += ['','## Business results from Hive','', '| Metric | Actual |','|---|---:|',
        *[f'| {k} | {as_num(kpi[k]):,} |' for k in ['orders','delivered_orders','gross_delivered_sales','delivered_refunds','net_delivered_sales']],
        f'| Web events | {as_num(seen["web.daily_engagement"]["total_events"]):,} |',
        f'| Web purchase events | {as_num(seen["web.daily_engagement"]["purchase_events"]):,} |','',
        '## Scope and limitations','',
        '- Hive reads independent Parquet serving snapshots, not Delta transaction directories. Delta remains authoritative.',
        '- Snapshots are version-pinned per table, not a cross-table atomic transaction. Run after upstream ETL completes, without concurrent writers.',
        '- Each run creates a new namespace and immutable-by-convention export. Old snapshots are retained; no automatic deletion or refresh.',
        '- Validation checks row counts and selected sums, not every cell or every derived KPI. The reference rows are historical context, not a requirement for future refreshes.',
        '- Synthetic independent datasets are never joined. Currency is unspecified; purchase events are not orders or revenue. 2026 order observations end on August 18 in the original snapshot.',
        '- Local filesystem, no HDFS/YARN or multi-node cluster; local MR is a teaching configuration, not a production recommendation.',
        '- Embedded Derby is for one HiveServer2 instance. No production authentication or TLS; host port bound to loopback only.',
        '- Hive export volume is writable for metadata/location compatibility; the original Bronze/Silver/Gold paths are not mounted into Hive.',
        '- Git commit/push and restart persistence testing are separate tasks.','',
        '## References','',
        '- https://hive.apache.org/docs/latest/admin/setting-up-hive-with-docker/',
        '- https://hive.apache.org/docs/latest/language/languagemanual-ddl/',
        '- https://hive.apache.org/development/gettingstarted-latest/','']
    path=ROOT/'documentation/hive/Phase_6_Hive_Report.md'
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text('\n'.join(report))
    pointer=EXPORT/'latest_validated.json'
    tmp=pointer.with_suffix('.tmp')
    tmp.write_text(json.dumps({'run':run,'databases':dbs,'manifest':f'{run}/manifest.json'},indent=2)+'\n')
    tmp.replace(pointer)
    print('Report:',path)
    print('PHASE 6 VALIDATION PASSED',flush=True)

if __name__=='__main__':
    main()
CP6_FILE
# Refuse to overwrite manually edited source files.
for f in docker/hive-compose.yml config/hive/hive-site.xml hive/phase6_export.py hive/phase6_validate.py; do
  if [[ -e "$f" ]] && ! cmp -s "$stage/$f" "$f"; then
    echo "Refusing to overwrite modified $f; review it before rerunning." >&2; exit 1
  fi
done
for f in docker/hive-compose.yml config/hive/hive-site.xml hive/phase6_export.py hive/phase6_validate.py; do
  mkdir -p "$(dirname "$f")"
  [[ -e "$f" ]] || cp "$stage/$f" "$f"
  echo "Ready: $f"
done
python -m py_compile hive/phase6_export.py hive/phase6_validate.py
compose=(docker compose -f docker/hive-compose.yml)
"${compose[@]}" config --quiet
# Stop only our Hive service while Spark exports snapshots to conserve local memory.
"${compose[@]}" stop hive
if ! docker image inspect apache/hive:4.0.0 >/dev/null 2>&1; then
  "${compose[@]}" pull hive
fi
free -h
df -h . /tmp
# Gold snapshot exports never write to the original Delta tables.
echo '=== Steps 151-155: Export version-pinned Gold tables and generate Hive DDL ==='
python hive/phase6_export.py
# Named volume persists Derby across restarts; initialize ownership of this service's volume only.
"${compose[@]}" run --rm --no-deps --user 0 --entrypoint /bin/sh hive -c 'mkdir -p /opt/hive/data/warehouse /opt/hive/data/warehouse_external && chown 1000:1000 /opt/hive/data /opt/hive/data/warehouse /opt/hive/data/warehouse_external'
echo '=== Steps 156-157: Start HiveServer2 and check Beeline readiness ==='
"${compose[@]}" up -d hive
ready=0
for attempt in $(seq 1 30); do
  if timeout -k 5s 90s docker exec commercepulse-hive /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000/default -n hive --silent=true --showHeader=false --outputformat=csv2 -e 'SELECT 1;' >logs/phase6/readiness.out 2>logs/phase6/readiness.err && grep -qx '1' logs/phase6/readiness.out; then
    ready=1; break
  fi
  echo "Hive readiness attempt $attempt/30"
  sleep 5
done
if [[ "$ready" != 1 ]]; then
  "${compose[@]}" logs --tail=100 hive >&2
  cat logs/phase6/readiness.err >&2
  echo 'HiveServer2 did not become ready; inspect logs.' >&2
  exit 1
fi
echo '=== Steps 158-165: Register external tables and partitions, validate, query and report ==='
python hive/phase6_validate.py
"${compose[@]}" ps
cat datasets/hive_exports/latest_validated.json
echo 'Review report and Git status. No Git changes were committed automatically.'
