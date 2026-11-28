"""Steps 126, 127, 131-133: reconcile lineage, quality, Gold totals and generate actual report."""
import os
from pathlib import Path
from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F
from phase4_common import (ROOT, BRONZE, SILVER, QUARANTINE, GOLD, LINEAGE, KEY,
                           EXPECTED, RULES, start_spark, read_delta, check, calendar_rows)


def unique_keys(df, keys, label):
    check(not df.groupBy(*keys).count().filter('count > 1').take(1), f'Duplicate {label} keys')


def totals(df):
    r = df.agg(F.sum('total_events').alias('events'), F.sum('purchase_events').alias('purchases')).first()
    return int(r['events'] or 0), int(r['purchases'] or 0)


def main():
    spark = start_spark('CommercePulse-Phase4-Validation')
    bronze = silver = quarantine = None
    try:
        bronze = spark.read.parquet(str(BRONZE)).select(*LINEAGE).persist(StorageLevel.DISK_ONLY)
        silver = read_delta(spark, SILVER).persist(StorageLevel.DISK_ONLY)
        quarantine = read_delta(spark, QUARANTINE).persist(StorageLevel.DISK_ONLY)
        b, s, q = bronze.count(), silver.count(), quarantine.count()
        check(b == EXPECTED and b == s + q and s > 0, 'Bronze/Silver/quarantine counts do not reconcile')
        unique_keys(bronze, KEY, 'Bronze Kafka coordinate')
        check(not bronze.filter('topic IS NULL OR partition IS NULL OR offset IS NULL').take(1), 'Null Kafka coordinates')
        unique_keys(silver, ['event_id'], 'Silver event ID')
        # Reconcile the full lineage and raw JSON multiset, not just row counts.
        output = silver.select(*LINEAGE).unionByName(quarantine.select(*LINEAGE))
        check(not bronze.exceptAll(output).take(1), 'Source lineage or raw JSON missing')
        check(not output.exceptAll(bronze).take(1), 'Unexpected or duplicate output lineage/raw JSON')
        for name in RULES['required_fields']:
            bad = F.col(name).isNull()
            if name != 'event_timestamp':
                bad = bad | (F.trim(F.col(name)) == '')
            check(not silver.filter(bad).take(1), f'Invalid required Silver field: {name}')
        check(not silver.filter(F.col('session_duration_sec') < RULES['minimum_duration_seconds']).take(1), 'Negative Silver duration')
        check(not quarantine.filter(F.col('rejection_reasons').isNull() | (F.size('rejection_reasons') == 0)).take(1), 'Unexplained quarantine row')
        purchases = silver.filter(F.col('event_type') == 'purchase').count()
        print(f'BRONZE={b} SILVER={s} QUARANTINE={q} PURCHASE_EVENTS={purchases}', flush=True)
        gold_metrics = []
        for name, keys in [('daily_engagement', ['event_date']), ('daily_device', ['event_date', 'device_type']),
                           ('daily_event_type', ['event_date', 'event_type']),
                           ('session_summary', ['user_id', 'session_id'])]:
            df = read_delta(spark, GOLD / name)
            unique_keys(df, keys, name)
            events, p = totals(df)
            check((events, p) == (s, purchases), f'Gold totals mismatch: {name}')
            rows = df.count()
            if name == 'session_summary':
                check(rows == silver.select('user_id', 'session_id').distinct().count(), 'Session key count mismatch')
            gold_metrics.append((name, rows, events, p))
        festive = read_delta(spark, GOLD / 'festive_engagement')
        unique_keys(festive, ['festival', 'festival_date'], 'festival')
        actual = {(r['festival'], r['festival_date']): (r['total_events'], r['purchase_events'])
                  for r in festive.select('festival', 'festival_date', 'total_events', 'purchase_events').collect()}
        # Independently reconcile each festival with already validated daily totals.
        daily_rows = read_delta(spark, GOLD / 'daily_engagement').select('event_date', 'total_events', 'purchase_events').collect()
        expected = {}
        for name, day, lo, hi in calendar_rows():
            rows = [r for r in daily_rows if lo <= r['event_date'] <= hi]
            if rows:
                expected[(name, day)] = (sum(r['total_events'] for r in rows), sum(r['purchase_events'] for r in rows))
        check(actual == expected, 'Festival window totals mismatch')
        ev, pu = totals(festive)
        check(ev <= s and pu <= purchases, 'Festival totals exceed Silver')
        gold_metrics.append(('festive_engagement', festive.count(), ev, pu))
        history = DeltaTable.forPath(spark, str(SILVER)).history()
        history.select('version', 'timestamp', 'operation').show(10, truncate=False)
        latest = history.agg(F.max('version')).first()[0]
        snapshot = spark.read.format('delta').option('versionAsOf', latest).load(str(SILVER)).count()
        check(snapshot == s, 'Silver versioned read mismatch')
        rejection = quarantine.select(F.explode('rejection_reasons').alias('reason')).groupBy('reason').count().orderBy('reason').collect()
        flags = silver.select(F.explode('quality_flags').alias('flag')).groupBy('flag').count().orderBy('flag').collect()
        report = [
            '# CommercePulse — Phase 4 Medallion Architecture', '',
            '## Implementation', '',
            '- Bronze: existing Parquet snapshot, not modified.',
            '- Silver: standardized Delta records; invalid/conflicting records and extra identical duplicates preserved in quarantine.',
            '- Gold: daily, device, event type, observed session keys and festive-window aggregates.',
            '- Local full-snapshot writes; overwrite creates new Delta versions, not duplicate appends.', '',
            '## Actual validation results', '',
            '| Metric | Actual |', '|---|---:|',
            f'| Bronze rows | {b:,} |', f'| Silver rows | {s:,} |', f'| Quarantine rows | {q:,} |',
            f'| Purchase events in Silver | {purchases:,} |', f'| Silver Delta version | {latest} |',
            '| Bronze lineage/raw JSON multiset reconciliation | PASS |',
            '| Silver required fields and unique event IDs | PASS |',
            '| Gold event/purchase total reconciliation | PASS |',
            '| Festival window reconciliation | PASS |', '| Versioned Silver read | PASS |', '',
            '## Gold tables', '', '| Table | Rows | Events | Purchase events |', '|---|---:|---:|---:|']
        report += [f'| {n} | {r:,} | {e:,} | {p:,} |' for n, r, e, p in gold_metrics]
        report += ['', '## Rejection reasons (may overlap)', '']
        report += [f'- {r["reason"]}: {r["count"]:,}' for r in rejection] or ['- None']
        report += ['', '## Silver quality flags (may overlap)', '']
        report += [f'- {r["flag"]}: {r["count"]:,}' for r in flags] or ['- None']
        report += ['', '## Limitations and design decisions', '',
                   '- UTC is a processing convention; the original source timezone is unconfirmed.',
                   '- Long durations are retained and flagged, not treated as automatically invalid.',
                   '- Conflicting duplicate IDs are quarantined; exact duplicates keep the lowest Kafka coordinate.',
                   '- Session key (user_id, session_id) is a candidate grouping, not a proven customer journey.',
                   '- Purchase events are not orders, revenue or conversion rates.',
                   '- Festival windows are +/- 7 days around selected holiday dates; counts reflect observed events only, not full population activity or causal effects.',
                   '- Holiday dates: official Himachal Pradesh 2024, Goa 2025 and CAG 2026 calendars (see phase4_common.py).',
                   '- Single local writer; Delta transactions are per table, not atomic across the pipeline.',
                   '- Gold checks cover totals, key uniqueness and festive reconciliation, not every derived metric.',
                   '- No live Kafka ingestion, distributed cluster, Hive or Airflow execution in this phase.',
                   '- Git commit and push must be performed and verified separately.', '']
        path = Path(os.environ.get(
            'CP_PHASE4_REPORT',
            str(ROOT / 'documentation/medallion/Phase_4_Medallion_Report.md')
        ))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('\n'.join(report), encoding='utf-8')
        print('Report:', path, flush=True)
        print('PHASE 4 VALIDATION PASSED', flush=True)
    finally:
        for df in [bronze, silver, quarantine]:
            if df is not None:
                df.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
