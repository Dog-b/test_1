-- 航空公司日统计视图
CREATE MATERIALIZED VIEW IF NOT EXISTS iceberg.radar.airline_daily
COMMENT '航空公司日统计视图'
AS
SELECT 
    airline,
    stat_date,
    COUNT(DISTINCT flightId) AS flight_count,
    SUM(total_minutes) AS total_flying_minutes,
    AVG(daily_avg_speed) AS avg_speed,
    AVG(daily_avg_altitude) AS avg_altitude,
    SUM(CASE WHEN avg_speed_range = 'HIGH' THEN 1 ELSE 0 END) AS high_speed_flights,
    SUM(CASE WHEN avg_speed_range = 'MEDIUM' THEN 1 ELSE 0 END) AS medium_speed_flights,
    SUM(CASE WHEN avg_speed_range = 'LOW' THEN 1 ELSE 0 END) AS low_speed_flights
FROM iceberg.radar.daily_aggregation
GROUP BY airline, stat_date;