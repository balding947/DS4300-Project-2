-- BQ1: Which municipalities lose the most rides per dock on wet days compared with dry days?
-- Departures per dock per day by GBFS region, counting only the stations in service that day (capacity from
-- GBFS). Every wet day is compared with the region's average DRY day of the same month and day type, so the
-- growth in riding (and in stations) over the quarter does not leak into the rain effect.
-- departures_lost_per_wet_day = expected minus actual departures, averaged over the wet days.
-- Saved Athena query. Standard SQL (CTEs, CAST AS DOUBLE): runs on Amazon Athena (Trino) and on Floci's Athena (DuckDB).
WITH region_day AS (
    SELECT region_name,
           trip_date,
           trip_month,
           day_type,
           precip_category,
           COUNT(*)                                         AS stations,
           SUM(capacity)                                    AS docks,
           CAST(SUM(departures) AS DOUBLE) / SUM(capacity)  AS per_dock
    FROM {gold}.station_day_weather
    GROUP BY region_name, trip_date, trip_month, day_type, precip_category
),
dry_same_month AS (
    SELECT region_name,
           trip_month,
           day_type,
           AVG(per_dock) AS base_per_dock
    FROM region_day
    WHERE precip_category = 'Dry'
    GROUP BY region_name, trip_month, day_type
),
scored AS (
    SELECT r.region_name,
           r.precip_category,
           r.stations,
           r.docks,
           r.per_dock,
           b.base_per_dock,
           CASE WHEN r.precip_category IN ('Light rain', 'Heavy rain') THEN 1 ELSE 0 END AS wet
    FROM region_day r
    JOIN dry_same_month b
      ON b.region_name = r.region_name
     AND b.trip_month = r.trip_month
     AND b.day_type = r.day_type
),
region AS (
    SELECT region_name,
           MAX(stations)                                                                AS stations,
           MAX(docks)                                                                   AS docks,
           SUM(CASE WHEN precip_category = 'Dry' THEN 1 ELSE 0 END)                     AS dry_days,
           SUM(wet)                                                                     AS wet_days,
           AVG(CASE WHEN precip_category = 'Dry' THEN per_dock END)                     AS dry_per_dock,
           AVG(CASE WHEN precip_category = 'Light rain' THEN per_dock END)              AS light_per_dock,
           AVG(CASE WHEN precip_category = 'Heavy rain' THEN per_dock END)              AS heavy_per_dock,
           SUM(CASE WHEN wet = 1 THEN per_dock END)
             / SUM(CASE WHEN wet = 1 THEN base_per_dock END)                            AS wet_ratio,
           SUM(CASE WHEN precip_category = 'Heavy rain' THEN per_dock END)
             / SUM(CASE WHEN precip_category = 'Heavy rain' THEN base_per_dock END)     AS heavy_ratio,
           AVG(CASE WHEN wet = 1 THEN (base_per_dock - per_dock) * docks END)           AS lost_per_wet_day
    FROM scored
    GROUP BY region_name
),
result AS (
    SELECT region_name,
           stations,
           docks,
           dry_days,
           wet_days,
           ROUND(dry_per_dock, 3)               AS dry_departures_per_dock,
           ROUND(light_per_dock, 3)             AS light_rain_departures_per_dock,
           ROUND(heavy_per_dock, 3)             AS heavy_rain_departures_per_dock,
           ROUND(100.0 * (wet_ratio - 1), 1)    AS pct_change_wet_vs_dry,
           ROUND(100.0 * (heavy_ratio - 1), 1)  AS pct_change_heavy_vs_dry,
           ROUND(lost_per_wet_day, 0)           AS departures_lost_per_wet_day
    FROM region
)
SELECT * FROM result
ORDER BY pct_change_wet_vs_dry, region_name
