-- Trip volume and net recorded charges by pickup location category.
-- total_revenue is the net sum of recorded total_amount (refunds/adjustments
-- included), not verified cash collected. Unknown, N/A and EWR are TLC location
-- categories, not NYC boroughs.
SELECT
    pickup_borough,
    total_trips,
    ROUND(100.0 * total_trips / SUM(total_trips) OVER (), 2) AS trip_share_pct,
    CAST(ROUND(total_revenue, 2) AS DECIMAL(18, 2)) AS recorded_charges,
    ROUND(100.0 * total_revenue / NULLIF(SUM(total_revenue) OVER (), 0), 2) AS charge_share_pct,
    ROUND(avg_revenue_per_trip, 2) AS avg_charge_per_trip
FROM nyc_mobility.gold_borough_trip_summary
WHERE year = 2024 AND month = 1
ORDER BY total_trips DESC;
