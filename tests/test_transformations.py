from datetime import datetime

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.transformation.build_daily_gold_data import (
    build_daily_summary,
    missing_report_dates,
    REPORT_START,
    REPORT_END,
)
from src.transformation.build_gold_data import build_borough_summary
from src.transformation.clean_taxi_data import clean_taxi_rows
from src.transformation.enrich_taxi_data import enrich_taxi_zones


def taxi_schema():
    return StructType([
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("passenger_count", LongType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
    ])


def test_negative_duration_is_rejected_and_reconciliation(spark):
    rows = [
        (datetime(2024, 1, 1, 10, 0), datetime(2024, 1, 1, 9, 0), 1, 10.0, 12.0, 1.0, 1, 2),
        (datetime(2024, 1, 1, 10, 0), datetime(2024, 1, 1, 10, 10), None, -3.0, -2.0, 0.0, 1, 2),
        (datetime(2024, 1, 1, 10, 0), datetime(2024, 1, 1, 10, 6), 2, 5.0, 6.0, 0.1, 1, 2),
    ]
    df = spark.createDataFrame(rows, taxi_schema())
    retained, rejected = clean_taxi_rows(df)

    assert retained.count() == 2
    assert rejected.count() == 1
    assert retained.count() + rejected.count() == df.count()
    assert retained.filter(F.col("is_negative_fare")).count() == 1
    assert retained.filter(F.col("is_passenger_count_missing")).count() == 1


def test_speed_and_duration_threshold_boundaries(spark):
    rows = [
        (datetime(2024, 1, 1, 10, 0), datetime(2024, 1, 1, 10, 30), 1, 10.0, 12.0, 50.0, 1, 2),
        (datetime(2024, 1, 1, 11, 0), datetime(2024, 1, 1, 14, 0), 1, 10.0, 12.0, 300.0, 1, 2),
        (datetime(2024, 1, 1, 12, 0), datetime(2024, 1, 1, 12, 0), 1, 10.0, 12.0, 0.0, 1, 2),
    ]
    df = spark.createDataFrame(rows, taxi_schema())
    retained, _ = clean_taxi_rows(df)
    values = {r["trip_duration_min"]: r for r in retained.select(
        "trip_duration_min", "avg_speed_mph", "is_speed_outlier", "is_duration_outlier"
    ).collect()}

    assert values[30.0]["avg_speed_mph"] == 100.0
    assert values[30.0]["is_speed_outlier"] is False
    assert values[30.0]["is_duration_outlier"] is False
    assert values[180.0]["is_speed_outlier"] is False
    assert values[180.0]["is_duration_outlier"] is False
    assert values[0.0]["avg_speed_mph"] is None
    assert values[0.0]["is_speed_outlier"] is False


def test_lookup_join_preserves_rows_and_marks_unmatched(spark):
    taxi = spark.createDataFrame(
        [(1, 2), (999, 2)],
        StructType([
            StructField("PULocationID", IntegerType(), True),
            StructField("DOLocationID", IntegerType(), True),
        ]),
    )
    zones = spark.createDataFrame(
        [(1, "Manhattan", "One"), (2, "Queens", "Two")],
        ["LocationID", "Borough", "Zone"],
    )
    enriched = enrich_taxi_zones(taxi, zones)

    assert enriched.count() == 2
    assert enriched.filter(F.col("pickup_zone").isNull()).count() == 1
    assert enriched.filter(F.col("dropoff_zone").isNull()).count() == 0


def test_duplicate_lookup_keys_are_rejected(spark):
    taxi = spark.createDataFrame([(1, 2)], ["PULocationID", "DOLocationID"])
    zones = spark.createDataFrame(
        [(1, "A", "One"), (1, "B", "Duplicate")],
        ["LocationID", "Borough", "Zone"],
    )
    with pytest.raises(ValueError, match="duplicate LocationID"):
        enrich_taxi_zones(taxi, zones)


def gold_input(spark):
    zones = [
        ("Manhattan", "M1", "D1", 5.0, 30.0, 50.0, 20.0),
        ("Manhattan", "M2", "D2", -1.0, 10.0, 50.0, 10.0),
        ("Queens", "Q1", "D3", 4.0, 5.0, -20.0, 10.0),
    ]
    return spark.createDataFrame(zones, [
        "pickup_borough", "pickup_zone", "dropoff_zone",
        "trip_distance", "trip_duration_min", "total_amount",
        "avg_speed_mph",
    ])


def test_gold_known_input_and_negative_amount(spark):
    df = gold_input(spark)
    gold = build_borough_summary(df)
    by_borough = {r["pickup_borough"]: r for r in gold.collect()}

    assert by_borough["Manhattan"]["total_trips"] == 2
    assert by_borough["Manhattan"]["valid_distance_trips"] == 1
    assert by_borough["Queens"]["total_revenue"] == -20.0
    assert by_borough["Queens"]["valid_distance_trips"] == 1


def test_approximate_median_and_null_distance_handling(spark):
    df = spark.createDataFrame(
        [
            ("A", 1.0, 10.0, 10.0),
            ("A", 3.0, 20.0, 10.0),
            ("A", None, 30.0, 10.0),
        ],
        ["pickup_borough", "trip_distance", "trip_duration_min", "avg_speed_mph"],
    ).withColumn("total_amount", F.lit(10.0))
    gold = build_borough_summary(df)
    row = gold.filter(F.col("pickup_borough") == "A").first()

    assert row["total_trips"] == 3
    assert row["valid_distance_trips"] == 2
    assert row["median_trip_distance"] in (1.0, 3.0)


def test_daily_date_boundaries(spark):
    rows = [
        (datetime(2023, 12, 31, 23, 59), 1.0, 10.0, 1.0, 10.0),
        (datetime(2024, 1, 1, 0, 0), 1.0, 10.0, 1.0, 10.0),
        (datetime(2024, 1, 31, 23, 59), 1.0, 10.0, 1.0, 10.0),
        (datetime(2024, 2, 1, 0, 0), 1.0, 10.0, 1.0, 10.0),
        (None, 1.0, 10.0, 1.0, 10.0),
    ]
    df = spark.createDataFrame(rows, [
        "tpep_pickup_datetime", "trip_distance", "trip_duration_min",
        "avg_speed_mph", "total_amount",
    ])
    dated = df.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    in_window = dated.filter(
        (F.col("pickup_date") >= F.lit(REPORT_START))
        & (F.col("pickup_date") < F.lit(REPORT_END))
    )
    daily = build_daily_summary(in_window)

    assert daily.count() == 2
    assert daily.agg(F.sum("total_trips")).first()[0] == 2
    assert missing_report_dates({REPORT_START, REPORT_END.replace(month=1, day=31)}) == [
        REPORT_START.replace(day=d) for d in range(2, 31)
    ]


def test_missing_dates_helper_reports_calendar_gaps():
    observed = {REPORT_START, REPORT_START.replace(day=2)}
    missing = missing_report_dates(observed)
    assert missing[0] == REPORT_START.replace(day=3)
    assert len(missing) == 29


def test_parquet_write_and_read(tmp_path, spark):
    df = gold_input(spark)
    gold = build_borough_summary(df)
    output = tmp_path / "gold"
    gold.write.mode("overwrite").parquet(str(output))
    reread = spark.read.parquet(str(output))

    assert reread.count() == 2
    assert reread.columns == gold.columns
