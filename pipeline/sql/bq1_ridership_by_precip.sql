-- BQ1: How much does rain reduce daily Bluebikes ridership?
-- Average trips per day by precipitation category, compared with dry days of the same day type
-- (weekday vs weekend/holiday), with the member / casual split.
-- Saved Athena query. Standard SQL (CTEs, CAST AS DOUBLE): runs on Amazon Athena (Trino) and on Floci's Athena (DuckDB).
WITH agg AS (
    SELECT day_type,
           precip_category,
           MIN(precip_order)                                          AS precip_order,
           COUNT(*)                                                   AS days,
           AVG(CAST(total_trips AS DOUBLE))                           AS avg_trips,
           AVG(CAST(member_trips AS DOUBLE))                          AS avg_member_trips,
           AVG(CAST(casual_trips AS DOUBLE))                          AS avg_casual_trips,
           SUM(CAST(casual_trips AS DOUBLE)) / SUM(CAST(total_trips AS DOUBLE)) AS casual_share,
           AVG(trips_per_dock)                                        AS avg_trips_per_dock
    FROM {gold}.daily_weather_ridership
    GROUP BY day_type, precip_category
),
result AS (
    SELECT a.day_type,
           a.precip_category,
           a.precip_order,
           a.days,
           ROUND(a.avg_trips, 0)                                                   AS avg_daily_trips,
           ROUND(a.avg_member_trips, 0)                                            AS avg_daily_member_trips,
           ROUND(a.avg_casual_trips, 0)                                            AS avg_daily_casual_trips,
           ROUND(a.casual_share, 3)                                                AS casual_share,
           ROUND(a.avg_trips_per_dock, 2)                                          AS avg_trips_per_dock,
           ROUND(100.0 * (a.avg_trips - d.avg_trips) / d.avg_trips, 1)             AS pct_trips_vs_dry,
           ROUND(100.0 * (a.avg_member_trips - d.avg_member_trips) / d.avg_member_trips, 1) AS pct_member_vs_dry,
           ROUND(100.0 * (a.avg_casual_trips - d.avg_casual_trips) / d.avg_casual_trips, 1) AS pct_casual_vs_dry
    FROM agg a
    JOIN agg d
      ON d.day_type = a.day_type
     AND d.precip_category = 'Dry'
)
SELECT * FROM result
ORDER BY day_type DESC, precip_order
