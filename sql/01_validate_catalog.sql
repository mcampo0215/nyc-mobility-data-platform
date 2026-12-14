-- Reconcile the cataloged S3 data with verified local pipeline results.
-- Expected (local run, January 2024):
--   enriched Silver rows 2,964,568; recorded charges 79,454,508.28
--   pickup range 2002-12-31 22:59:39 .. 2024-02-01 00:01:15 (timestamp without time zone)
--   in-window [2024-01-01, 2024-02-01) trips 2,964,550; charges 79,454,065.50
--   borough Gold: 8 rows summing to 2,964,568 trips; daily Gold: 31 dates

-- 1. Silver row count, charges, timestamp range and null boroughs.
SELECT
    COUNT(*) AS silver_rows,
    ROUND(SUM(CAST(total_amount AS DECIMAL(18, 2))), 2) AS recorded_charges,
    MIN(tpep_pickup_datetime) AS min_pickup,
    MAX(tpep_pickup_datetime) AS max_pickup,
    COUNT_IF(pickup_borough IS NULL) AS null_pickup_borough,
    COUNT_IF(tpep_pickup_datetime >= TIMESTAMP '2024-01-01 00:00:00'
         AND tpep_pickup_datetime <  TIMESTAMP '2024-02-01 00:00:00') AS in_window_trips,
    ROUND(SUM(CAST(total_amount AS DECIMAL(18, 2))) FILTER (
        WHERE tpep_pickup_datetime >= TIMESTAMP '2024-01-01 00:00:00'
          AND tpep_pickup_datetime <  TIMESTAMP '2024-02-01 00:00:00'), 2) AS in_window_charges
FROM nyc_mobility.silver_yellow_taxi_enriched
WHERE year = 2024 AND month = 1;

-- 2. Borough Gold against a fresh aggregation of Silver (differences should be 0).
--    Partition filters sit inside the CTEs so the FULL OUTER JOIN still exposes
--    categories missing from either side (they would show NULL differences).
WITH silver AS (
    SELECT
        pickup_borough,
        COUNT(*) AS trips,
        COUNT_IF(trip_duration_min > 0 AND avg_speed_mph <= 100 AND trip_distance >= 0) AS valid_trips,
        SUM(total_amount) AS charges
    FROM nyc_mobility.silver_yellow_taxi_enriched
    WHERE year = 2024 AND month = 1
    GROUP BY pickup_borough
),
gold AS (
    SELECT pickup_borough, total_trips, valid_distance_trips, total_revenue
    FROM nyc_mobility.gold_borough_trip_summary
    WHERE year = 2024 AND month = 1
)
SELECT
    COALESCE(g.pickup_borough, s.pickup_borough) AS pickup_borough,
    g.total_trips,
    g.total_trips - s.trips AS trip_diff,
    g.valid_distance_trips - s.valid_trips AS valid_trip_diff,
    ROUND(g.total_revenue - s.charges, 2) AS charge_diff
FROM gold AS g
FULL OUTER JOIN silver AS s ON g.pickup_borough = s.pickup_borough
ORDER BY g.total_trips DESC;

-- 3. Daily Gold shape and totals.
SELECT
    COUNT(*) AS days,
    COUNT(DISTINCT pickup_date) AS distinct_days,
    MIN(pickup_date) AS first_day,
    MAX(pickup_date) AS last_day,
    SUM(total_trips) AS trips,
    CAST(ROUND(SUM(total_revenue), 2) AS DECIMAL(18, 2)) AS recorded_charges
FROM nyc_mobility.gold_daily_trip_summary
WHERE year = 2024 AND month = 1;
