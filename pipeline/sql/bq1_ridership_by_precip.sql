-- BQ1: How much does rain reduce daily Bluebikes ridership?
-- Every day is compared with its expected demand if it had been dry: the average DRY day of the same month
-- and day type (weekday vs weekend/holiday). Riding grows from July to September as students return, and
-- most wet days fall in September, so comparing with all dry days would understate the rain effect;
-- pct_vs_all_dry_days shows that naive comparison next to the matched one.
-- Averages are rounded to whole trips before the percentages are taken, so each percentage can be
-- recomputed from the columns shown (and a dry day compared with dry days is exactly 0).
-- Saved Athena query. Standard SQL (CTEs, CAST AS DOUBLE): runs on Amazon Athena (Trino) and on Floci's Athena (DuckDB).
WITH days AS (
    SELECT trip_month,
           day_type,
           precip_category,
           precip_order,
           CAST(total_trips AS DOUBLE)  AS trips,
           CAST(member_trips AS DOUBLE) AS members,
           CAST(casual_trips AS DOUBLE) AS casuals,
           trips_per_dock
    FROM {gold}.daily_weather_ridership
),
dry_same_month AS (
    SELECT trip_month,
           day_type,
           AVG(trips)   AS base_trips,
           AVG(members) AS base_members,
           AVG(casuals) AS base_casuals
    FROM days
    WHERE precip_category = 'Dry'
    GROUP BY trip_month, day_type
),
dry_any_month AS (
    SELECT day_type,
           ROUND(AVG(trips), 0) AS all_dry_trips
    FROM days
    WHERE precip_category = 'Dry'
    GROUP BY day_type
),
agg AS (
    SELECT d.day_type,
           d.precip_category,
           MIN(d.precip_order)            AS precip_order,
           COUNT(*)                       AS days,
           ROUND(AVG(d.trips), 0)         AS avg_trips,
           ROUND(AVG(b.base_trips), 0)    AS expected_trips,
           ROUND(AVG(d.members), 0)       AS avg_members,
           ROUND(AVG(b.base_members), 0)  AS expected_members,
           ROUND(AVG(d.casuals), 0)       AS avg_casuals,
           ROUND(AVG(b.base_casuals), 0)  AS expected_casuals,
           SUM(d.casuals) / SUM(d.trips)  AS casual_share,
           AVG(d.trips_per_dock)          AS avg_trips_per_dock
    FROM days d
    JOIN dry_same_month b
      ON b.trip_month = d.trip_month
     AND b.day_type = d.day_type
    GROUP BY d.day_type, d.precip_category
),
result AS (
    SELECT a.day_type,
           a.precip_category,
           a.precip_order,
           a.days,
           a.avg_trips                                                                    AS avg_daily_trips,
           a.expected_trips                                                               AS expected_if_dry,
           ROUND(100.0 * (a.avg_trips - a.expected_trips) / a.expected_trips, 1)          AS pct_vs_dry_same_month,
           ROUND(100.0 * (a.avg_trips - x.all_dry_trips) / x.all_dry_trips, 1)            AS pct_vs_all_dry_days,
           a.avg_members                                                                  AS avg_daily_member_trips,
           a.avg_casuals                                                                  AS avg_daily_casual_trips,
           ROUND(100.0 * (a.avg_members - a.expected_members) / a.expected_members, 1)    AS pct_member_vs_dry,
           ROUND(100.0 * (a.avg_casuals - a.expected_casuals) / a.expected_casuals, 1)    AS pct_casual_vs_dry,
           ROUND(a.casual_share, 3)                                                       AS casual_share,
           ROUND(a.avg_trips_per_dock, 2)                                                 AS avg_trips_per_dock
    FROM agg a
    JOIN dry_any_month x
      ON x.day_type = a.day_type
)
SELECT * FROM result
ORDER BY day_type DESC, precip_order
