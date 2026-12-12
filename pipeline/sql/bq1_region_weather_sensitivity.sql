-- BQ1: Which municipalities lose the most rides per dock on wet days compared with dry days?
-- Departures per dock per day (station capacity from GBFS) by GBFS region and precipitation category.
-- Saved Athena query. Standard SQL (CTEs, CAST AS DOUBLE): runs on Amazon Athena (Trino) and on Floci's Athena (DuckDB).
WITH region_day AS (
    SELECT region_name,
           trip_date,
           precip_category,
           COUNT(*)        AS stations,
           SUM(capacity)   AS docks,
           SUM(departures) AS departures
    FROM {gold}.station_day_weather
    GROUP BY region_name, trip_date, precip_category
),
region AS (
    SELECT region_name,
           MAX(stations)                                                              AS stations,
           MAX(docks)                                                                 AS docks,
           SUM(CASE WHEN precip_category = 'Dry' THEN 1 ELSE 0 END)                   AS dry_days,
           SUM(CASE WHEN precip_category <> 'Dry' THEN 1 ELSE 0 END)                  AS wet_days,
           AVG(CASE WHEN precip_category = 'Dry' THEN CAST(departures AS DOUBLE) / docks END)        AS dry_per_dock,
           AVG(CASE WHEN precip_category = 'Light rain' THEN CAST(departures AS DOUBLE) / docks END) AS light_per_dock,
           AVG(CASE WHEN precip_category = 'Heavy rain' THEN CAST(departures AS DOUBLE) / docks END) AS heavy_per_dock,
           AVG(CASE WHEN precip_category <> 'Dry' THEN CAST(departures AS DOUBLE) / docks END)       AS wet_per_dock
    FROM region_day
    GROUP BY region_name
),
result AS (
    SELECT region_name,
           stations,
           docks,
           dry_days,
           wet_days,
           ROUND(dry_per_dock, 3)                                          AS dry_departures_per_dock,
           ROUND(light_per_dock, 3)                                        AS light_rain_departures_per_dock,
           ROUND(heavy_per_dock, 3)                                        AS heavy_rain_departures_per_dock,
           ROUND(100.0 * (wet_per_dock - dry_per_dock) / dry_per_dock, 1)   AS pct_change_wet_vs_dry,
           ROUND(100.0 * (heavy_per_dock - dry_per_dock) / dry_per_dock, 1) AS pct_change_heavy_vs_dry,
           ROUND((dry_per_dock - wet_per_dock) * docks, 0)                 AS departures_lost_per_wet_day
    FROM region
)
SELECT * FROM result
ORDER BY pct_change_wet_vs_dry, region_name
