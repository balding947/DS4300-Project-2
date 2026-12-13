-- BQ1 detail: every dry day with a high of 90 F or more, next to its expected demand (the average dry
-- 65-89 F day of the same month and day type). Shows which days carry the heat effect in
-- bq1_ridership_by_temperature; a Friday marked Weekend/Holiday is a federal holiday.
-- Saved Athena query. Standard SQL (CTEs, CAST AS DOUBLE): runs on Amazon Athena (Trino) and on Floci's Athena (DuckDB).
WITH dry AS (
    SELECT trip_date,
           trip_month,
           day_of_week,
           day_type,
           tmax_f,
           temp_band,
           total_trips,
           CAST(total_trips AS DOUBLE) AS trips
    FROM {gold}.daily_weather_ridership
    WHERE precip_category = 'Dry'
),
pleasant_or_warm AS (
    SELECT trip_month,
           day_type,
           AVG(trips) AS base_trips,
           COUNT(*)   AS base_days
    FROM dry
    WHERE temp_band IN ('Pleasant (65-79F)', 'Warm (80-89F)')
    GROUP BY trip_month, day_type
),
result AS (
    SELECT d.trip_date,
           d.day_of_week,
           d.day_type,
           d.tmax_f,
           d.total_trips,
           ROUND(b.base_trips, 0)                                   AS expected_at_65_89F,
           b.base_days                                              AS baseline_days,
           ROUND(100.0 * (d.trips - b.base_trips) / b.base_trips, 1) AS pct_vs_expected
    FROM dry d
    JOIN pleasant_or_warm b
      ON b.trip_month = d.trip_month
     AND b.day_type = d.day_type
    WHERE d.temp_band = 'Hot (90F+)'
)
SELECT * FROM result
ORDER BY trip_date
