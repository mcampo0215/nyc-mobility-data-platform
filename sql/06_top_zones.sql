-- Busiest pickup zones, dropoff zones and pickup -> dropoff pairs (all retained
-- January 2024 Silver trips, including the few with out-of-month timestamps).
SELECT
    pickup_borough,
    pickup_zone,
    COUNT(*) AS trips,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS trip_share_pct
FROM nyc_mobility.silver_yellow_taxi_enriched
WHERE year = 2024 AND month = 1
GROUP BY pickup_borough, pickup_zone
ORDER BY trips DESC
LIMIT 10;

SELECT
    dropoff_borough,
    dropoff_zone,
    COUNT(*) AS trips,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS trip_share_pct
FROM nyc_mobility.silver_yellow_taxi_enriched
WHERE year = 2024 AND month = 1
GROUP BY dropoff_borough, dropoff_zone
ORDER BY trips DESC
LIMIT 10;

SELECT
    pickup_zone,
    dropoff_zone,
    COUNT(*) AS trips,
    ROUND(APPROX_PERCENTILE(trip_distance, 0.5), 2) AS median_miles
FROM nyc_mobility.silver_yellow_taxi_enriched
WHERE year = 2024 AND month = 1
GROUP BY pickup_zone, dropoff_zone
ORDER BY trips DESC
LIMIT 10;
