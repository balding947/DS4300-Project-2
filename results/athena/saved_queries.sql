-- BQ1 - bq1_ridership_by_precip: Average daily trips by precipitation category vs. dry days of the same month and day type
-- saved query id 2468f142-8cd9-4809-a2c3-e058eac61ef6
WITH days AS (
    SELECT trip_month,
           day_type,
           precip_category,
           precip_order,
           CAST(total_trips AS DOUBLE)  AS trips,
           CAST(member_trips AS DOUBLE) AS members,
           CAST(casual_trips AS DOUBLE) AS casuals,
           trips_per_dock
    FROM bluebikes_gold.daily_weather_ridership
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
ORDER BY day_type DESC, precip_order;

-- BQ1 - bq1_ridership_by_temperature: Dry days only: average daily trips by temperature band vs. 65-89 F days of the same month and day type
-- saved query id b88ebfa9-f072-472a-b317-0e7bdf50f154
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
    FROM bluebikes_gold.daily_weather_ridership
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
ORDER BY temp_band_order;

-- BQ1 - bq1_hot_days_vs_expected: Each dry 90 F+ day vs. the average dry 65-89 F day of the same month and day type
-- saved query id 2a5a449a-28fb-4a3a-921d-635fbe92cb37
WITH dry AS (
    SELECT trip_date,
           trip_month,
           day_of_week,
           day_type,
           tmax_f,
           temp_band,
           total_trips,
           CAST(total_trips AS DOUBLE) AS trips
    FROM bluebikes_gold.daily_weather_ridership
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
ORDER BY trip_date;

-- BQ1 - bq1_region_weather_sensitivity: Departures per dock on wet vs. dry days of the same month and day type, by municipality (GBFS region)
-- saved query id a3618fe0-f998-4c63-a0ef-7e961a04a19a
WITH region_day AS (
    SELECT region_name,
           trip_date,
           trip_month,
           day_type,
           precip_category,
           COUNT(*)                                         AS stations,
           SUM(capacity)                                    AS docks,
           CAST(SUM(departures) AS DOUBLE) / SUM(capacity)  AS per_dock
    FROM bluebikes_gold.station_day_weather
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
ORDER BY pct_change_wet_vs_dry, region_name;

-- BQ2 - bq2_station_turnover_good_days: Top 15 stations by dock turnover on good riding days
-- saved query id eac697a9-4169-4f50-b242-395b2be02431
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
    HAVING COUNT(*) >= 10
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
-- saved query id 8de68341-d293-4bff-8128-02da6988f058
WITH good AS (
    SELECT station_id,
           station_name,
           region_name,
           capacity,
           COUNT(*)                        AS good_days,
           AVG(CAST(departures AS DOUBLE)) AS avg_departures,
           AVG(CAST(arrivals AS DOUBLE))   AS avg_arrivals,
           AVG(CAST(net_flow AS DOUBLE))   AS avg_net_flow
    FROM bluebikes_gold.station_day_weather
    WHERE is_good_riding_day
    GROUP BY station_id, station_name, region_name, capacity
    HAVING COUNT(*) >= 10
),
ranked AS (
    SELECT station_id,
           station_name,
           region_name,
           capacity,
           good_days,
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

