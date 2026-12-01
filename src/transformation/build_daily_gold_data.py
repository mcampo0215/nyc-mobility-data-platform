"""Build the daily Gold trip summary from enriched Silver data.

Run from the repository root:
    python -m src.transformation.build_daily_gold_data

Grain: one row per pickup_date within the reporting window
[REPORT_START, REPORT_END). Records outside the window stay in Silver and are
counted/logged here rather than silently dropped.

pickup_date is derived with to_date() from tpep_pickup_datetime, which is
stored as timestamp_ntz (TLC local wall-clock time, no timezone offset), so
the date is independent of spark.sql.session.timeZone; no conversion occurs.

Metric definitions match the borough summary (see build_gold_data.py):
total_revenue is net recorded charges, medians are approximate, and the
valid-distance rule is a heuristic.
"""

import logging
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.transformation.build_gold_data import (
    ENRICHED_PATH,
    REVENUE_TOLERANCE,
    decimal_total_amount,
    row_level_failures,
    valid_distance_condition,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DAILY_GOLD_PATH = PROJECT_ROOT / 'data/gold/daily_trip_summary_2024_01'

REPORT_START = date(2024, 1, 1)
REPORT_END = date(2024, 2, 1)  # exclusive

EXPECTED_SCHEMA = {
    'pickup_date': T.DateType(),
    'total_trips': T.LongType(),
    'total_revenue': T.DoubleType(),
    'avg_revenue_per_trip': T.DoubleType(),
    'avg_valid_trip_distance': T.DoubleType(),
    'valid_distance_trips': T.LongType(),
    'avg_trip_duration_min': T.DoubleType(),
    'median_trip_duration_min': T.DoubleType(),
}

logger = logging.getLogger(__name__)


class DailyGoldValidationError(Exception):
    pass


def with_pickup_date(df: DataFrame) -> DataFrame:
    return df.withColumn('pickup_date', F.to_date('tpep_pickup_datetime'))


def in_report_window():
    return (F.col('pickup_date') >= F.lit(REPORT_START)) & (F.col('pickup_date') < F.lit(REPORT_END))


def window_profile(dated_df: DataFrame) -> dict:
    """Count records by reporting-window status; nulls are counted separately."""
    return dated_df.agg(
        F.count('*').alias('all_records'),
        F.count(F.when(in_report_window(), 1)).alias('in_window'),
        F.count(F.when(F.col('pickup_date').isNotNull() & ~in_report_window(), 1)).alias('out_of_window'),
        F.count(F.when(F.col('pickup_date').isNull(), 1)).alias('null_date'),
    ).first().asDict()


def build_daily_summary(in_window_df: DataFrame) -> DataFrame:
    is_valid_distance = valid_distance_condition()
    positive_duration = F.when(F.col('trip_duration_min') > 0, F.col('trip_duration_min'))

    return (
        in_window_df.groupBy('pickup_date')
        .agg(
            F.count('*').alias('total_trips'),
            F.sum('total_amount').alias('total_revenue'),
            F.avg('total_amount').alias('avg_revenue_per_trip'),
            F.avg(F.when(is_valid_distance, F.col('trip_distance'))).alias('avg_valid_trip_distance'),
            F.count(F.when(is_valid_distance, 1)).alias('valid_distance_trips'),
            F.avg(positive_duration).alias('avg_trip_duration_min'),
            F.percentile_approx(positive_duration, 0.5).alias('median_trip_duration_min'),
        )
        .orderBy('pickup_date')
    )


def missing_report_dates(observed: set[date]) -> list[date]:
    days = (REPORT_END - REPORT_START).days
    return [d for d in (REPORT_START + timedelta(n) for n in range(days)) if d not in observed]


def validate_daily_summary(gold_df: DataFrame, in_window_df: DataFrame) -> list[date]:
    """Raise DailyGoldValidationError on failures; return missing dates (reported, not fatal)."""
    failures = []

    actual_schema = {f.name: f.dataType for f in gold_df.schema.fields}
    if actual_schema != EXPECTED_SCHEMA:
        failures.append(f'Schema mismatch: {actual_schema}')

    rows = gold_df.collect()
    dates = [r['pickup_date'] for r in rows]
    if len(dates) != len(set(dates)):
        failures.append('Duplicate pickup_date values')
    outside = [d for d in dates if d is None or not (REPORT_START <= d < REPORT_END)]
    if outside:
        failures.append(f'Dates outside reporting window: {outside}')

    expected_trips = in_window_df.count()
    gold_trips = sum(r['total_trips'] for r in rows)
    if gold_trips != expected_trips:
        failures.append(f'Sum of total_trips {gold_trips} != in-window Silver count {expected_trips}')

    failures.extend(row_level_failures(rows, 'pickup_date'))

    expected_revenue = decimal_total_amount(in_window_df)
    gold_revenue = Decimal(str(sum(r['total_revenue'] for r in rows)))
    revenue_diff = abs(gold_revenue - expected_revenue)
    if revenue_diff > REVENUE_TOLERANCE:
        failures.append(f'Revenue mismatch: Gold {gold_revenue} vs in-window Silver {expected_revenue}')

    logger.info('Daily rows: %d | date range: %s to %s', len(rows), min(dates, default=None), max(dates, default=None))
    logger.info('Trips: Gold %d vs in-window Silver %d', gold_trips, expected_trips)
    logger.info('Revenue: Gold %s vs in-window Silver (decimal) %s | diff %s', gold_revenue, expected_revenue, revenue_diff)

    if failures:
        raise DailyGoldValidationError('; '.join(failures))
    return missing_report_dates(set(dates))


def main() -> int:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    spark = (
        SparkSession.builder
        .appName('NYC Taxi Daily Gold Analytics')
        .master('local[*]')
        .getOrCreate()
    )
    try:
        dated_df = with_pickup_date(spark.read.parquet(str(ENRICHED_PATH)))

        profile = window_profile(dated_df)
        logger.info('Reporting window %s to %s (exclusive): %s', REPORT_START, REPORT_END, profile)
        out_of_window = dated_df.filter(F.col('pickup_date').isNotNull() & ~in_report_window())
        if profile['out_of_window']:
            logger.warning('Excluded %d out-of-window records (retained in Silver):', profile['out_of_window'])
            out_of_window.groupBy('pickup_date').count().orderBy('pickup_date').show(truncate=False)
        if profile['null_date']:
            logger.warning('Excluded %d records with null pickup_date', profile['null_date'])

        in_window_df = dated_df.filter(in_report_window())
        build_daily_summary(in_window_df).write.mode('overwrite').parquet(str(DAILY_GOLD_PATH))
        logger.info('Daily Gold summary written to %s', DAILY_GOLD_PATH)

        gold_df = spark.read.parquet(str(DAILY_GOLD_PATH))
        gold_df.orderBy('pickup_date').show(40, truncate=False)
        missing = validate_daily_summary(gold_df, in_window_df)
        if missing:
            logger.warning('Dates with no trips (no zero rows generated): %s', missing)
        logger.info('Daily Gold summary validation passed')
        return 0
    except DailyGoldValidationError as exc:
        logger.error('Daily Gold validation failed: %s', exc)
        return 1
    except Exception:
        logger.exception('Daily Gold build failed')
        return 1
    finally:
        spark.stop()


if __name__ == '__main__':
    sys.exit(main())
