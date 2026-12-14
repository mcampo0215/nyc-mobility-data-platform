-- Glue Data Catalog definitions for the published datasets.
-- Run with: python -m src.cloud.athena_query sql/00_create_catalog.sql
-- ${BUCKET} is substituted by the runner. Statements are idempotent.
-- Spark's _SUCCESS markers are ignored by Athena (files starting with "_").

CREATE DATABASE IF NOT EXISTS nyc_mobility
COMMENT 'NYC TLC yellow taxi data platform';

CREATE EXTERNAL TABLE IF NOT EXISTS nyc_mobility.silver_yellow_taxi_enriched (
    vendorid INT,
    tpep_pickup_datetime TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    passenger_count BIGINT,
    trip_distance DOUBLE,
    ratecodeid BIGINT,
    store_and_fwd_flag STRING,
    pulocationid INT,
    dolocationid INT,
    payment_type BIGINT,
    fare_amount DOUBLE,
    extra DOUBLE,
    mta_tax DOUBLE,
    tip_amount DOUBLE,
    tolls_amount DOUBLE,
    improvement_surcharge DOUBLE,
    total_amount DOUBLE,
    congestion_surcharge DOUBLE,
    airport_fee DOUBLE,
    trip_duration_min DOUBLE,
    is_negative_fare BOOLEAN,
    is_passenger_count_missing BOOLEAN,
    avg_speed_mph DOUBLE,
    is_speed_outlier BOOLEAN,
    is_duration_outlier BOOLEAN,
    pickup_borough STRING,
    pickup_zone STRING,
    dropoff_borough STRING,
    dropoff_zone STRING
)
COMMENT 'Cleaned trips with quality flags and pickup/dropoff zones'
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/silver/yellow_taxi_enriched/';

ALTER TABLE nyc_mobility.silver_yellow_taxi_enriched ADD IF NOT EXISTS
PARTITION (year = 2024, month = 1)
LOCATION 's3://${BUCKET}/silver/yellow_taxi_enriched/year=2024/month=01/';

CREATE EXTERNAL TABLE IF NOT EXISTS nyc_mobility.gold_borough_trip_summary (
    pickup_borough STRING,
    total_trips BIGINT,
    avg_trip_distance DOUBLE,
    median_trip_distance DOUBLE,
    avg_valid_trip_distance DOUBLE,
    valid_distance_trips BIGINT,
    total_revenue DOUBLE,
    avg_revenue_per_trip DOUBLE,
    avg_trip_duration_min DOUBLE,
    median_trip_duration_min DOUBLE
)
COMMENT 'Monthly metrics by pickup borough; total_revenue = net recorded charges'
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/gold/borough_trip_summary/';

ALTER TABLE nyc_mobility.gold_borough_trip_summary ADD IF NOT EXISTS
PARTITION (year = 2024, month = 1)
LOCATION 's3://${BUCKET}/gold/borough_trip_summary/year=2024/month=01/';

CREATE EXTERNAL TABLE IF NOT EXISTS nyc_mobility.gold_daily_trip_summary (
    pickup_date DATE,
    total_trips BIGINT,
    total_revenue DOUBLE,
    avg_revenue_per_trip DOUBLE,
    avg_valid_trip_distance DOUBLE,
    valid_distance_trips BIGINT,
    avg_trip_duration_min DOUBLE,
    median_trip_duration_min DOUBLE
)
COMMENT 'Daily metrics for pickups in the reporting month window'
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/gold/daily_trip_summary/';

ALTER TABLE nyc_mobility.gold_daily_trip_summary ADD IF NOT EXISTS
PARTITION (year = 2024, month = 1)
LOCATION 's3://${BUCKET}/gold/daily_trip_summary/year=2024/month=01/';

SHOW TABLES IN nyc_mobility;
