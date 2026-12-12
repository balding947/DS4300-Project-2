-- BQ1 - bq1_ridership_by_precip: Average daily trips by precipitation category vs. dry days of the same day type
-- saved query id 67543121-99ef-4666-8aa0-6164c1b18559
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
    FROM bluebikes_gold.daily_weather_ridership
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
ORDER BY day_type DESC, precip_order;

-- BQ1 - bq1_ridership_by_temperature: Dry days only: average daily trips by temperature band
-- saved query id 1212bb8b-6b8a-4e63-ba13-67a346ff6c1b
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
    FROM bluebikes_gold.daily_weather_ridership
    WHERE precip_category = 'Dry'
    GROUP BY temp_band
)
SELECT * FROM result
ORDER BY temp_band_order;

-- BQ1 - bq1_region_weather_sensitivity: Departures per dock on dry vs. wet days, by municipality (GBFS region)
-- saved query id 432bcfc2-d100-4feb-a380-3d23aa214e33
WITH region_day AS (
    SELECT region_name,
           trip_date,
           precip_category,
           COUNT(*)        AS stations,
           SUM(capacity)   AS docks,
           SUM(departures) AS departures
    FROM bluebikes_gold.station_day_weather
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
ORDER BY pct_change_wet_vs_dry, region_name;

-- BQ2 - bq2_station_turnover_good_days: Top 15 stations by dock turnover on good riding days
-- saved query id 9b1de64e-3b97-40f5-a0bf-fe0d42e63c8b
WITH good AS (
    SELECT station_id,
           station_name,
           region_name,
           capacity,
           COUNT(*)                          AS good_days,
           AVG(CAST(departures AS DOUBLE))   AS avg_departures,
           AVG(CAST(arrivals AS DOUBLE))     AS avg_arrivals,
           AVG(turnover_per_dock)            AS avg_turnover_per_dock,
           AVG(CAST(net_flow AS DOUBLE))     AS avg_net_flow
    FROM bluebikes_gold.station_day_weather
    WHERE is_good_riding_day
    GROUP BY station_id, station_name, region_name, capacity
),
other AS (
    SELECT station_id,
           AVG(turnover_per_dock) AS other_turnover_per_dock
    FROM bluebikes_gold.station_day_weather
    WHERE NOT is_good_riding_day
    GROUP BY station_id
),
ranked AS (
    SELECT g.station_id,
           g.station_name,
           g.region_name,
           g.capacity,
           g.good_days,
           ROUND(g.avg_departures, 1)            AS avg_daily_departures,
           ROUND(g.avg_arrivals, 1)              AS avg_daily_arrivals,
           ROUND(g.avg_turnover_per_dock, 2)     AS turnover_per_dock_good_days,
           ROUND(o.other_turnover_per_dock, 2)   AS turnover_per_dock_other_days,
           ROUND(g.avg_net_flow, 1)              AS avg_daily_net_flow,
           RANK() OVER (ORDER BY g.avg_turnover_per_dock DESC) AS turnover_rank
    FROM good g
    LEFT JOIN other o
      ON o.station_id = g.station_id
)
SELECT * FROM ranked
WHERE turnover_rank <= 15
ORDER BY turnover_rank, station_id;

-- BQ2 - bq2_rebalancing_hotspots_good_days: Top 15 stations by daily net imbalance per dock on good riding days
-- saved query id 2b08aa98-d9fb-4ae4-afa1-bf88bc12b643
WITH good AS (
    SELECT station_id,
           station_name,
           region_name,
           capacity,
           AVG(CAST(departures AS DOUBLE)) AS avg_departures,
           AVG(CAST(arrivals AS DOUBLE))   AS avg_arrivals,
           AVG(CAST(net_flow AS DOUBLE))   AS avg_net_flow
    FROM bluebikes_gold.station_day_weather
    WHERE is_good_riding_day
    GROUP BY station_id, station_name, region_name, capacity
),
ranked AS (
    SELECT station_id,
           station_name,
           region_name,
           capacity,
           ROUND(avg_departures, 1)            AS avg_daily_departures,
           ROUND(avg_arrivals, 1)              AS avg_daily_arrivals,
           ROUND(avg_net_flow, 1)              AS avg_daily_net_flow,
           ROUND(avg_net_flow / capacity, 2)   AS net_flow_per_dock,
           CASE WHEN avg_net_flow < 0 THEN 'Empties: deliver bikes'
                ELSE 'Fills: remove bikes' END AS rebalancing_action,
           RANK() OVER (ORDER BY ABS(avg_net_flow) / capacity DESC) AS imbalance_rank
    FROM good
)
SELECT * FROM ranked
WHERE imbalance_rank <= 15
ORDER BY imbalance_rank, station_id;

