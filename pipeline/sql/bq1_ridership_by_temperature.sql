-- BQ1: How does heat change ridership? Dry days only, so rain does not blur the effect.
-- Saved Athena query. Standard SQL (CTEs, CAST AS DOUBLE): runs on Amazon Athena (Trino) and on Floci's Athena (DuckDB).
WITH result AS (
    SELECT temp_band,
           MIN(temp_band_order)                                                       AS temp_band_order,
           COUNT(*)                                                                   AS dry_days,
           SUM(CASE WHEN day_type = 'Weekday' THEN 1 ELSE 0 END)                      AS weekdays,
           ROUND(AVG(CAST(total_trips AS DOUBLE)), 0)                                 AS avg_daily_trips,
           ROUND(AVG(CASE WHEN day_type = 'Weekday' THEN CAST(total_trips AS DOUBLE) END), 0)  AS avg_weekday_trips,
           ROUND(AVG(CASE WHEN day_type <> 'Weekday' THEN CAST(total_trips AS DOUBLE) END), 0) AS avg_weekend_holiday_trips,
           ROUND(SUM(CAST(casual_trips AS DOUBLE)) / SUM(CAST(total_trips AS DOUBLE)), 3)     AS casual_share,
           ROUND(SUM(CAST(ebike_trips AS DOUBLE)) / SUM(CAST(total_trips AS DOUBLE)), 3)      AS ebike_share,
           ROUND(AVG(avg_duration_minutes), 1)                                        AS avg_trip_minutes
    FROM {gold}.daily_weather_ridership
    WHERE precip_category = 'Dry'
    GROUP BY temp_band
)
SELECT * FROM result
ORDER BY temp_band_order
