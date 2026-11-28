"""Run real Hive SQL through Beeline, reconcile results and publish a validated run pointer."""
import csv
import json
import re
import subprocess
import sys
from decimal import Decimal
import os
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
    path = Path(os.environ.get(
        'CP_PHASE6_REPORT',
        str(ROOT / 'documentation/hive/Phase_6_Hive_Report.md')
    ))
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
