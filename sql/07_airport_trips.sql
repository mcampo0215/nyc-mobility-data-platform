-- Airport trips using verified TLC zone IDs from taxi_zone_lookup.csv:
--   1 = Newark Airport (EWR), 132 = JFK Airport, 138 = LaGuardia Airport.
-- A trip between two airports appears once as a departure and once as an arrival.
-- Median duration uses positive durations only; distance uses the valid-distance rule.
WITH airports (location_id, airport) AS (
    VALUES (1, 'Newark (EWR)'), (132, 'JFK'), (138, 'LaGuardia')
),
airport_trips AS (
    SELECT a.airport, 'from airport' AS direction, t.*
    FROM nyc_mobility.silver_yellow_taxi_enriched AS t
    JOIN airports AS a ON t.pulocationid = a.location_id
    WHERE t.year = 2024 AND t.month = 1
    UNION ALL
    SELECT a.airport, 'to airport' AS direction, t.*
    FROM nyc_mobility.silver_yellow_taxi_enriched AS t
    JOIN airports AS a ON t.dolocationid = a.location_id
    WHERE t.year = 2024 AND t.month = 1
)
SELECT
    airport,
    direction,
    COUNT(*) AS trips,
    ROUND(AVG(total_amount), 2) AS avg_charge,
    ROUND(AVG(trip_distance) FILTER (
        WHERE trip_duration_min > 0 AND avg_speed_mph <= 100 AND trip_distance >= 0
    ), 2) AS avg_valid_miles,
    ROUND(APPROX_PERCENTILE(trip_duration_min, 0.5) FILTER (WHERE trip_duration_min > 0), 1) AS median_minutes,
    ROUND(100.0 * COUNT_IF(airport_fee > 0) / NULLIF(COUNT(*), 0), 1) AS pct_with_airport_fee
FROM airport_trips
GROUP BY airport, direction
ORDER BY trips DESC;
