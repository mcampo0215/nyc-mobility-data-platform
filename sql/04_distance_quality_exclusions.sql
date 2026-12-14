-- Why trips are excluded from the quality-filtered distance metrics, by
-- pickup location category. Each excluded trip is assigned its first failing
-- rule, so reason columns sum to excluded_trips. Excluded trips stay in Silver.
-- zero_distance_retained counts trips that pass the rule with 0 miles.
WITH classified AS (
    SELECT
        pickup_borough,
        trip_distance,
        CASE
            WHEN trip_duration_min IS NULL OR trip_duration_min <= 0 THEN 'non_positive_duration'
            WHEN avg_speed_mph IS NULL THEN 'missing_speed'
            WHEN avg_speed_mph > 100 THEN 'speed_over_100_mph'
            WHEN trip_distance IS NULL OR trip_distance < 0 THEN 'negative_or_missing_distance'
        END AS exclusion_reason
    FROM nyc_mobility.silver_yellow_taxi_enriched
    WHERE year = 2024 AND month = 1
)
SELECT
    COALESCE(pickup_borough, 'All') AS pickup_borough,
    COUNT(*) AS total_trips,
    COUNT(exclusion_reason) AS excluded_trips,
    ROUND(100.0 * COUNT(exclusion_reason) / NULLIF(COUNT(*), 0), 3) AS excluded_pct,
    COUNT_IF(exclusion_reason = 'non_positive_duration') AS non_positive_duration,
    COUNT_IF(exclusion_reason = 'missing_speed') AS missing_speed,
    COUNT_IF(exclusion_reason = 'speed_over_100_mph') AS speed_over_100_mph,
    COUNT_IF(exclusion_reason = 'negative_or_missing_distance') AS negative_or_missing_distance,
    COUNT_IF(exclusion_reason IS NULL AND trip_distance = 0) AS zero_distance_retained
FROM classified
GROUP BY ROLLUP (pickup_borough)
ORDER BY total_trips DESC;
