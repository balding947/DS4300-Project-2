-- BQ1: Does heat reduce ridership? Dry days only, so rain does not blur the effect.
-- Every dry day is compared with the average dry 65-89 F day of the same month and day type: all hot days
-- fall in July/August, before students return, and all cool ones in September, so a plain average per band
-- would mostly measure the month. worst/best_day_pct show how much single days vary around that expectation.
-- Saved Athena query. Standard SQL (CTEs, CAST AS DOUBLE): runs on Amazon Athena (Trino) and on Floci's Athena (DuckDB).
WITH dry AS (
    SELECT trip_month,
           day_type,
           temp_band,
           temp_band_order,
           CAST(total_trips AS DOUBLE) AS trips,
           casual_trips,
           ebike_trips,
           total_trips,
           avg_duration_minutes
    FROM {gold}.daily_weather_ridership
    WHERE precip_category = 'Dry'
),
pleasant_or_warm AS (
    SELECT trip_month,
           day_type,
           AVG(trips) AS base_trips
    FROM dry
    WHERE temp_band IN ('Pleasant (65-79F)', 'Warm (80-89F)')
    GROUP BY trip_month, day_type
),
scored AS (
    SELECT d.temp_band,
           d.temp_band_order,
           d.trip_month,
           d.day_type,
           d.trips,
           d.casual_trips,
           d.ebike_trips,
           d.total_trips,
           d.avg_duration_minutes,
           b.base_trips,
           d.trips / b.base_trips - 1 AS vs_expected
    FROM dry d
    JOIN pleasant_or_warm b
      ON b.trip_month = d.trip_month
     AND b.day_type = d.day_type
),
result AS (
    SELECT temp_band,
           MIN(temp_band_order)                                                        AS temp_band_order,
           COUNT(*)                                                                    AS dry_days,
           SUM(CASE WHEN day_type = 'Weekday' THEN 1 ELSE 0 END)                       AS weekdays,
           MIN(trip_month)                                                             AS first_month,
           MAX(trip_month)                                                             AS last_month,
           ROUND(AVG(trips), 0)                                                        AS avg_daily_trips,
           ROUND(AVG(base_trips), 0)                                                   AS expected_at_65_89F,
           ROUND(100.0 * (AVG(trips) - AVG(base_trips)) / AVG(base_trips), 1)          AS pct_vs_65_89F_same_month,
           ROUND(100.0 * MIN(vs_expected), 1)                                          AS worst_day_pct,
           ROUND(100.0 * MAX(vs_expected), 1)                                          AS best_day_pct,
           ROUND(SUM(CAST(casual_trips AS DOUBLE)) / SUM(CAST(total_trips AS DOUBLE)), 3) AS casual_share,
           ROUND(SUM(CAST(ebike_trips AS DOUBLE)) / SUM(CAST(total_trips AS DOUBLE)), 3)  AS ebike_share,
           ROUND(AVG(avg_duration_minutes), 1)                                         AS avg_trip_minutes
    FROM scored
    GROUP BY temp_band
)
SELECT * FROM result
ORDER BY temp_band_order
