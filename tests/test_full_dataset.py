from pathlib import Path

import pytest
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.skipif(
    not (ROOT / "data/silver/yellow_taxi_enriched_2024_01").exists(),
    reason="full January integration data is not present",
)
def test_full_january_reconciliation(spark):
    silver = spark.read.parquet(
        str(ROOT / "data/silver/yellow_taxi_enriched_2024_01")
    )
    borough = spark.read.parquet(
        str(ROOT / "data/gold/borough_trip_summary_2024_01")
    )
    daily = spark.read.parquet(
        str(ROOT / "data/gold/daily_trip_summary_2024_01")
    )

    dated = silver.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    in_window = dated.filter(
        (F.col("pickup_date") >= F.lit("2024-01-01").cast("date"))
        & (F.col("pickup_date") < F.lit("2024-02-01").cast("date"))
    )

    assert silver.count() == 2_964_568
    assert borough.count() == 8
    assert borough.agg(F.sum("total_trips")).first()[0] == silver.count()
    assert borough.filter(
        F.col("valid_distance_trips") > F.col("total_trips")
    ).count() == 0
    assert daily.count() == 31
    assert daily.select(F.countDistinct("pickup_date")).first()[0] == 31
    assert daily.agg(F.sum("total_trips")).first()[0] == in_window.count()
