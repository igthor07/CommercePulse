#!/usr/bin/env bash
export PYSPARK_SUBMIT_ARGS="${PYSPARK_SUBMIT_ARGS:---driver-memory 3g --conf spark.sql.inMemoryColumnarStorage.batchSize=1000 pyspark-shell}"
# Run from the CommercePulse repository root with its virtualenv activated.
set -Eeuo pipefail
trap 'echo "Phase 4 stopped at shell line $LINENO. Read the error above; do not delete Bronze or checkpoints." >&2' ERR
[[ -d .git && -d datasets/bronze/web_events ]] || { echo 'Run from CommercePulse repository root with Bronze data present.' >&2; exit 1; }
[[ -n ${VIRTUAL_ENV:-} ]] || { echo 'Activate the CommercePulse Python virtual environment first.' >&2; exit 1; }
python -c 'import pyspark, delta; from importlib.metadata import version; assert pyspark.__version__ == "3.5.9" and version("delta-spark") == "3.2.1", "Expected PySpark 3.5.9 and Delta 3.2.1"'
mkdir -p config spark/batch documentation/medallion
# Refuse to overwrite a different script if this installer is run again.
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
mkdir -p "$stage/config" "$stage/spark/batch"
cat > "$stage/config/web_events_quality_rules.json" <<'JSON'
{
    "required_fields": ["event_id", "session_id", "user_id", "event_type", "event_timestamp"],
    "trim_columns": ["event_id", "session_id", "user_id", "event_type", "device_type", "page_url"],
    "lowercase_columns": ["event_type", "device_type"],
    "optional_fields": ["device_type", "page_url", "session_duration_sec"],
    "minimum_duration_seconds": 0,
    "duration_warning_seconds": 3600,
    "duration_severe_warning_seconds": 86400,
    "deduplication_key": ["event_id"],
    "session_identity_columns": ["user_id", "session_id"],
    "spark_session_timezone": "UTC",
    "bronze_path": "datasets/bronze/web_events",
    "silver_path": "datasets/silver/web_events",
    "quarantine_path": "datasets/quarantine/web_events"
}
JSON
cat > "$stage/config/festival_calendar.csv" <<'CSV'
festival,festival_date
Holi,2024-03-25
Diwali,2024-10-31
Christmas,2024-12-25
Holi,2025-03-14
Diwali,2025-10-20
Christmas,2025-12-25
Holi,2026-03-04
Diwali,2026-11-08
Christmas,2026-12-25
CSV
cat > "$stage/spark/batch/phase4_common.py" <<'PY'
import csv
import json
import os
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]
RULES = json.loads((ROOT / 'config/web_events_quality_rules.json').read_text())
PAYLOAD = ['event_id', 'session_id', 'user_id', 'event_type', 'page_url',
           'device_type', 'event_timestamp', 'session_duration_sec']
LINEAGE = ['topic', 'partition', 'offset', 'event_key', 'kafka_timestamp', 'raw_json']
KEY = ['topic', 'partition', 'offset']
EXPECTED = int(os.environ.get('EXPECTED_BRONZE', '1010000'))
assert EXPECTED > 0
# Keep all writes inside the intended project output directories.
for key, path in [('bronze_path', 'datasets/bronze/web_events'),
                  ('silver_path', 'datasets/silver/web_events'),
                  ('quarantine_path', 'datasets/quarantine/web_events')]:
    if RULES[key] != path:
        raise ValueError(f'Unexpected {key}: {RULES[key]}')
assert RULES['deduplication_key'] == ['event_id']
assert RULES['session_identity_columns'] == ['user_id', 'session_id']
assert RULES['minimum_duration_seconds'] <= RULES['duration_warning_seconds'] < RULES['duration_severe_warning_seconds']
BRONZE = ROOT / RULES['bronze_path']
SILVER = ROOT / RULES['silver_path']
QUARANTINE = ROOT / RULES['quarantine_path']
GOLD = ROOT / 'datasets/gold'


def start_spark(name):
    builder = (SparkSession.builder.appName(name).master('local[2]')
               .config('spark.sql.shuffle.partitions', '8')
               .config('spark.sql.session.timeZone', RULES['spark_session_timezone'])
               .config('spark.databricks.delta.snapshotPartitions', '2')
               .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
               .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    return spark


def read_delta(spark, path):
    return spark.read.format('delta').load(str(path))


def write_delta(spark, df, path):
    path = Path(path)
    # No symlink escapes, and no destructive conversion of non-Delta data.
    if path.resolve() != path.absolute():
        raise RuntimeError(f'Refusing symlink output: {path}')
    if path.exists():
        if not path.is_dir():
            raise RuntimeError(f'Output is not a directory: {path}')
        if any(path.iterdir()) and not DeltaTable.isDeltaTable(spark, str(path)):
            raise RuntimeError(f'Refusing to overwrite existing non-Delta data: {path}')
    df.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').save(str(path))
    print('Saved:', path, flush=True)


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def count_if(condition):
    return F.count(F.when(condition, 1))


def calendar_rows():
    # Selected central/official Indian holiday dates, not every regional holiday.
    # https://himachal.gov.in/Content/HtmlPage?qs=LdEF%2BAuYkB4aag6pMJcXvw%3D%3D
    # https://dip.goa.gov.in/list-of-holidays-during-the-year-2025/
    # https://cag.gov.in/en/pages/single/page-defence-new-delhi-holidaylist
    with (ROOT / 'config/festival_calendar.csv').open(newline='') as handle:
        rows = [(r['festival'], date.fromisoformat(r['festival_date'])) for r in csv.DictReader(handle)]
    windows = sorted((d - timedelta(days=7), d + timedelta(days=7), name, d) for name, d in rows)
    check(bool(windows), 'Festival calendar is empty')
    check(all(a[1] < b[0] for a, b in zip(windows, windows[1:])), 'Festival windows overlap')
    return [(name, d, lo, hi) for lo, hi, name, d in windows]


def preflight():
    spark = start_spark('CommercePulse-Phase4-Preflight')
    try:
        # Verify Delta operations and actual time travel on temporary data.
        with TemporaryDirectory() as temp:
            path = str(Path(temp) / 'delta_test')
            spark.range(5).write.format('delta').save(path)
            spark.range(3).write.format('delta').mode('overwrite').save(path)
            check(read_delta(spark, path).count() == 3, 'Latest Delta read failed')
            check(spark.read.format('delta').option('versionAsOf', 0).load(path).count() == 5,
                  'Delta time travel failed')
            DeltaTable.forPath(spark, path).history().select('version', 'operation').show()
        print('DELTA READ/WRITE AND TIME TRAVEL PASSED', flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    preflight()
PY
cat > "$stage/spark/batch/bronze_to_silver.py" <<'PY'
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
PY
cat > "$stage/spark/batch/silver_to_gold.py" <<'PY'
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
PY
cat > "$stage/spark/batch/validate_phase4.py" <<'PY'
"""Steps 126, 127, 131-133: reconcile lineage, quality, Gold totals and generate actual report."""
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
        path = ROOT / 'documentation/medallion/Phase_4_Medallion_Report.md'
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
PY
# Check all destination files before copying anything. Existing Step 120 JSON may differ only in formatting.
python - "$stage" <<'PY'
import json
import sys
from pathlib import Path
stage = Path(sys.argv[1])
for src in stage.rglob('*'):
    if not src.is_file():
        continue
    dst = Path(src.relative_to(stage))
    if dst.exists():
        same = (json.loads(src.read_text()) == json.loads(dst.read_text())) if dst.suffix == '.json' else (src.read_bytes() == dst.read_bytes())
        if not same:
            raise SystemExit(f'Existing file differs: {dst}. Review manually before running; not overwritten.')
for src in stage.rglob('*'):
    if src.is_file():
        dst = Path(src.relative_to(stage))
        if not dst.exists():
            dst.write_bytes(src.read_bytes())
        print('Ready:', dst)
PY
python -m py_compile spark/batch/phase4_common.py spark/batch/bronze_to_silver.py spark/batch/silver_to_gold.py spark/batch/validate_phase4.py
# The four processes run sequentially. Failure stops the subsequent commands.
export EXPECTED_BRONZE="${EXPECTED_BRONZE:-1010000}"
echo '=== Delta preflight / time travel ==='
python spark/batch/phase4_common.py
echo '=== Steps 121-125: Bronze -> Silver + Quarantine ==='
python spark/batch/bronze_to_silver.py
echo '=== Steps 128-130: Silver -> Gold ==='
python spark/batch/silver_to_gold.py
echo '=== Steps 126-127, 131-133: Validation and report ==='
python spark/batch/validate_phase4.py
echo 'Phase 4 local implementation and validation finished. Review the report before Git commit/push.'
git status --short
