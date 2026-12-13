-- BQ2: On good riding days (dry, high 65-89 F), which stations turn their docks over most often?
-- Turnover per dock = (departures + arrivals) / GBFS capacity, averaged over the good riding days on which
-- the station was in service. Only stations in service on at least {min_good_days} good days are ranked, so a
-- station that opened at the end of the quarter cannot top the list on a handful of days.
-- Returns the top 15 stations (ties share a rank).
-- Saved Athena query. Standard SQL (CTEs, window functions): runs on Amazon Athena (Trino) and on Floci's Athena (DuckDB).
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
    FROM {gold}.station_day_weather
    WHERE is_good_riding_day
    GROUP BY station_id, station_name, region_name, capacity
    HAVING COUNT(*) >= {min_good_days}
),
other AS (
    SELECT station_id,
           AVG(turnover_per_dock) AS other_turnover_per_dock
    FROM {gold}.station_day_weather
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
ORDER BY turnover_rank, station_id
