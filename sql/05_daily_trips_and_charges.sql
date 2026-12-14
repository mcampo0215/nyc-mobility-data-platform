-- Daily trip counts and net recorded charges for pickups in
-- [2024-01-01, 2024-02-01). The 7-day trailing average covers fewer days for
-- the first six dates (days_in_average shows how many).
SELECT
    pickup_date,
    FORMAT_DATETIME(CAST(pickup_date AS TIMESTAMP), 'EEE') AS weekday,
    total_trips,
    CAST(ROUND(total_revenue, 2) AS DECIMAL(18, 2)) AS recorded_charges,
    ROUND(avg_revenue_per_trip, 2) AS avg_charge_per_trip,
    ROUND(AVG(total_trips) OVER w, 0) AS trips_7day_avg,
    COUNT(*) OVER w AS days_in_average
FROM nyc_mobility.gold_daily_trip_summary
WHERE year = 2024 AND month = 1
WINDOW w AS (ORDER BY pickup_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
ORDER BY pickup_date;

-- Weekday vs weekend. Charge per trip is weighted (total charges / total trips),
-- not an average of daily averages. January 1 (holiday) is counted as a weekday.
SELECT
    CASE WHEN DAY_OF_WEEK(pickup_date) IN (6, 7) THEN 'weekend' ELSE 'weekday' END AS day_type,
    COUNT(*) AS days,
    SUM(total_trips) AS trips,
    ROUND(1.0 * SUM(total_trips) / COUNT(*), 0) AS avg_trips_per_day,
    ROUND(SUM(total_revenue) / NULLIF(SUM(total_trips), 0), 2) AS charge_per_trip
FROM nyc_mobility.gold_daily_trip_summary
WHERE year = 2024 AND month = 1
GROUP BY 1
ORDER BY 1;
