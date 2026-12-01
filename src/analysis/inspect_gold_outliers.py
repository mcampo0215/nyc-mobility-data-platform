"""Diagnostic (read-only) review of records behind unusual Gold metrics.

Not part of the pipeline: prints investigations used to justify quality rules
and documented limitations. Writes nothing.
"""

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENRICHED_PATH = PROJECT_ROOT / 'data/silver/yellow_taxi_enriched_2024_01'

TRIP_COLUMNS = [
    'pickup_borough', 'pickup_zone', 'dropoff_zone', 'trip_distance',
    'trip_duration_min', 'avg_speed_mph', 'RatecodeID', 'payment_type',
    'fare_amount', 'total_amount',
]


def brooklyn_longest_trips(df):
    print('TOP 10 LONGEST BROOKLYN PICKUP TRIPS:')
    df.filter(F.col('pickup_borough') == 'Brooklyn').select(
        'pickup_zone', 'dropoff_zone', 'trip_distance',
        'trip_duration_min', 'avg_speed_mph', 'is_speed_outlier',
    ).orderBy(F.desc('trip_distance')).show(10, truncate=False)


def non_borough_category_profile(df):
    subset = df.filter(F.col('pickup_borough').isin('N/A', 'EWR'))

    print('N/A AND EWR PROFILE:')
    subset.groupBy('pickup_borough').agg(
        F.count('*').alias('trips'),
        F.sum(F.when(F.col('trip_distance') == 0, 1).otherwise(0)).alias('zero_distance'),
        F.sum(F.when(F.col('trip_duration_min') < 1, 1).otherwise(0)).alias('under_1_min'),
        F.sum(F.when(F.col('total_amount') < 0, 1).otherwise(0)).alias('negative_amount'),
        F.sum(F.when(F.col('total_amount') > 200, 1).otherwise(0)).alias('amount_over_200'),
    ).show(truncate=False)

    print('N/A AND EWR BY RATE CODE (5 = negotiated fare):')
    subset.groupBy('pickup_borough', 'RatecodeID').count().orderBy(
        'pickup_borough', F.desc('count')
    ).show(truncate=False)

    print('N/A AND EWR HIGHEST AMOUNTS:')
    subset.select(*TRIP_COLUMNS).orderBy(F.desc('total_amount')).show(10, truncate=False)


def extreme_records(df):
    print('LONGEST DURATIONS:')
    df.select(*TRIP_COLUMNS).orderBy(F.desc('trip_duration_min')).show(10, truncate=False)

    print('HIGHEST TOTAL AMOUNTS:')
    df.select(*TRIP_COLUMNS).orderBy(F.desc('total_amount')).show(10, truncate=False)

    print('LOWEST TOTAL AMOUNTS:')
    df.select(*TRIP_COLUMNS).orderBy('total_amount').show(10, truncate=False)


def amount_precision(df):
    print('TOTAL_AMOUNT VALUES NOT AT CENT PRECISION:')
    df.select(
        F.count(F.when(F.col('total_amount').isNull(), 1)).alias('null_amounts'),
        F.count(
            F.when(F.abs(F.col('total_amount') - F.round('total_amount', 2)) > 1e-9, 1)
        ).alias('sub_cent_amounts'),
    ).show()


def main():
    spark = (
        SparkSession.builder
        .appName('NYC Taxi Gold Outlier Diagnostics')
        .master('local[*]')
        .getOrCreate()
    )
    try:
        df = spark.read.parquet(str(ENRICHED_PATH))
        brooklyn_longest_trips(df)
        non_borough_category_profile(df)
        extreme_records(df)
        amount_precision(df)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
