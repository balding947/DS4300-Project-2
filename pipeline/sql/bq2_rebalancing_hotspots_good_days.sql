-- BQ2: On good riding days, which stations are most out of balance relative to their size?
-- Net flow = arrivals - departures; negative = station empties (deliver bikes), positive = fills (remove bikes).
-- Returns the top 15 stations by absolute net flow per dock (ties share a rank).
-- Saved Athena query. Standard SQL (CTEs, window functions): runs on Amazon Athena (Trino) and on Floci's Athena (DuckDB).
WITH good AS (
    SELECT station_id,
           station_name,
           region_name,
           capacity,
           AVG(CAST(departures AS DOUBLE)) AS avg_departures,
           AVG(CAST(arrivals AS DOUBLE))   AS avg_arrivals,
           AVG(CAST(net_flow AS DOUBLE))   AS avg_net_flow
    FROM {gold}.station_day_weather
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
ORDER BY imbalance_rank, station_id
