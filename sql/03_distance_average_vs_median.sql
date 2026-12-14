-- Average vs median trip distance, and the quality-filtered average.
-- A mean far above the median indicates a long right tail / extreme values.
-- Borough rows come from Gold (Spark percentile_approx). The "All" row is
-- recomputed from Silver because averages and medians cannot be combined from
-- subgroup values; Athena's approx_percentile may differ slightly from Spark's.
-- Valid distance rule: trip_duration_min > 0 AND avg_speed_mph <= 100 AND trip_distance >= 0.
WITH by_borough AS (
    SELECT
        pickup_borough,
        total_trips,
        avg_trip_distance,
        median_trip_distance,
        avg_valid_trip_distance,
        valid_distance_trips
    FROM nyc_mobility.gold_borough_trip_summary
    WHERE year = 2024 AND month = 1
),
overall AS (
    SELECT
        'All' AS pickup_borough,
        COUNT(*) AS total_trips,
        AVG(trip_distance) AS avg_trip_distance,
        APPROX_PERCENTILE(trip_distance, 0.5) AS median_trip_distance,
        AVG(trip_distance) FILTER (
            WHERE trip_duration_min > 0 AND avg_speed_mph <= 100 AND trip_distance >= 0
        ) AS avg_valid_trip_distance,
        COUNT_IF(trip_duration_min > 0 AND avg_speed_mph <= 100 AND trip_distance >= 0) AS valid_distance_trips
    FROM nyc_mobility.silver_yellow_taxi_enriched
    WHERE year = 2024 AND month = 1
)
SELECT
    pickup_borough,
    total_trips,
    ROUND(avg_trip_distance, 2) AS avg_miles,
    ROUND(median_trip_distance, 2) AS median_miles,
    ROUND(avg_trip_distance - median_trip_distance, 2) AS mean_minus_median,
    ROUND(avg_valid_trip_distance, 2) AS avg_valid_miles,
    ROUND(100.0 * valid_distance_trips / NULLIF(total_trips, 0), 2) AS valid_pct
FROM (SELECT * FROM by_borough UNION ALL SELECT * FROM overall)
ORDER BY total_trips DESC;
