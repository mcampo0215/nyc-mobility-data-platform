"""Build the borough-level Gold trip summary from enriched Silver data.

Metric notes:
- total_revenue is the net sum of recorded total_amount values, including
  negative adjustments/refunds. It represents recorded charges, not verified
  cash collected.
- "Valid distance" metrics use a heuristic quality rule (duration > 0,
  speed <= 100 mph, distance >= 0). Flagged records stay in Silver; the rule
  only controls which records feed the filtered distance metrics.
- Medians use Spark's percentile_approx and are approximate.
- Unknown, N/A and EWR are TLC location categories, not NYC boroughs.
"""

import logging
import math
import sys
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENRICHED_PATH = PROJECT_ROOT / 'data/silver/yellow_taxi_enriched_2024_01'
GOLD_PATH = PROJECT_ROOT / 'data/gold/borough_trip_summary_2024_01'

MAX_VALID_SPEED_MPH = 100
REVENUE_TOLERANCE = Decimal('0.01')

EXPECTED_SCHEMA = {
    'pickup_borough': T.StringType(),
    'total_trips': T.LongType(),
    'avg_trip_distance': T.DoubleType(),
    'median_trip_distance': T.DoubleType(),
    'avg_valid_trip_distance': T.DoubleType(),
    'valid_distance_trips': T.LongType(),
    'total_revenue': T.DoubleType(),
    'avg_revenue_per_trip': T.DoubleType(),
    'avg_trip_duration_min': T.DoubleType(),
    'median_trip_duration_min': T.DoubleType(),
}

logger = logging.getLogger(__name__)


class GoldValidationError(Exception):
    pass


def valid_distance_condition():
    return (
        (F.col('trip_duration_min') > 0)
        & (F.col('avg_speed_mph') <= MAX_VALID_SPEED_MPH)
        & (F.col('trip_distance') >= 0)
    )


def build_borough_summary(df: DataFrame) -> DataFrame:
    is_valid_distance = valid_distance_condition()
    positive_duration = F.when(F.col('trip_duration_min') > 0, F.col('trip_duration_min'))

    return (
        df.groupBy('pickup_borough')
        .agg(
            F.count('*').alias('total_trips'),
            F.avg('trip_distance').alias('avg_trip_distance'),
            F.percentile_approx('trip_distance', 0.5).alias('median_trip_distance'),
            F.avg(F.when(is_valid_distance, F.col('trip_distance'))).alias('avg_valid_trip_distance'),
            F.count(F.when(is_valid_distance, 1)).alias('valid_distance_trips'),
            F.sum('total_amount').alias('total_revenue'),
            F.avg('total_amount').alias('avg_revenue_per_trip'),
            F.avg(positive_duration).alias('avg_trip_duration_min'),
            F.percentile_approx(positive_duration, 0.5).alias('median_trip_duration_min'),
        )
        .orderBy(F.desc('total_trips'))
    )


def decimal_total_amount(df: DataFrame) -> Decimal:
    # Source amounts are cent-denominated doubles; an exact decimal sum separates
    # float rounding noise from real discrepancies.
    total = df.agg(F.sum(F.col('total_amount').cast(T.DecimalType(18, 2)))).first()[0]
    return total if total is not None else Decimal('0')


def row_level_failures(rows, key: str) -> list[str]:
    """Checks shared by Gold summaries: no nulls/non-finite values, valid <= total."""
    failures = []
    for r in rows:
        if r['valid_distance_trips'] > r['total_trips']:
            failures.append(f'{r[key]}: valid_distance_trips > total_trips')
        for name, value in r.asDict().items():
            if value is None:
                failures.append(f'{r[key]}: {name} is null')
            elif isinstance(value, float) and not math.isfinite(value):
                failures.append(f'{r[key]}: {name} is non-finite ({value})')
    return failures


def validate_borough_summary(gold_df: DataFrame, silver_df: DataFrame) -> None:
    """Raise GoldValidationError listing every failed check."""
    failures = []

    actual_schema = {f.name: f.dataType for f in gold_df.schema.fields}
    if actual_schema != EXPECTED_SCHEMA:
        failures.append(f'Schema mismatch: {actual_schema}')

    rows = gold_df.collect()
    categories = [r['pickup_borough'] for r in rows]
    silver_categories = {
        r['pickup_borough'] for r in silver_df.select('pickup_borough').distinct().collect()
    }
    if len(categories) != len(set(categories)):
        failures.append(f'Duplicate pickup categories: {categories}')
    if set(categories) != silver_categories:
        failures.append(f'Categories {sorted(map(str, categories))} != Silver {sorted(map(str, silver_categories))}')

    silver_count = silver_df.count()
    gold_trips = sum(r['total_trips'] for r in rows)
    if gold_trips != silver_count:
        failures.append(f'Sum of total_trips {gold_trips} != Silver count {silver_count}')

    failures.extend(row_level_failures(rows, 'pickup_borough'))

    silver_revenue = decimal_total_amount(silver_df)
    gold_revenue = Decimal(str(sum(r['total_revenue'] for r in rows)))
    revenue_diff = abs(gold_revenue - silver_revenue)
    if revenue_diff > REVENUE_TOLERANCE:
        failures.append(f'Revenue mismatch: Gold {gold_revenue} vs Silver {silver_revenue}')

    logger.info('Gold rows: %d | categories: %d', len(rows), len(set(categories)))
    logger.info('Trips: Gold %d vs Silver %d', gold_trips, silver_count)
    logger.info('Revenue: Gold %s vs Silver (decimal) %s | diff %s', gold_revenue, silver_revenue, revenue_diff)

    if failures:
        raise GoldValidationError('; '.join(failures))


def main() -> int:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    spark = (
        SparkSession.builder
        .appName('NYC Taxi Gold Analytics')
        .master('local[*]')
        .getOrCreate()
    )
    try:
        silver_df = spark.read.parquet(str(ENRICHED_PATH))
        logger.info('Enriched Silver records: %d', silver_df.count())

        borough_df = build_borough_summary(silver_df)
        borough_df.write.mode('overwrite').parquet(str(GOLD_PATH))
        logger.info('Gold borough summary written to %s', GOLD_PATH)

        gold_df = spark.read.parquet(str(GOLD_PATH))
        gold_df.orderBy(F.desc('total_trips')).show(truncate=False)
        validate_borough_summary(gold_df, silver_df)
        logger.info('Gold borough summary validation passed')
        return 0
    except GoldValidationError as exc:
        logger.error('Gold validation failed: %s', exc)
        return 1
    except Exception:
        logger.exception('Gold build failed')
        return 1
    finally:
        spark.stop()


if __name__ == '__main__':
    sys.exit(main())
