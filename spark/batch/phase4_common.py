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
