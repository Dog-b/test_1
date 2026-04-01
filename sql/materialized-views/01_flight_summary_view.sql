-- 航班摘要物化视图
CREATE MATERIALIZED VIEW IF NOT EXISTS iceberg.radar.flight_summary
COMMENT '航班运行摘要视图'
AS
SELECT 
    flightId,
    callsign,
    airline,
    DATE(window_start) AS flight_date,
    SUM(record_count) AS total_records,
    AVG(avg_speed) AS avg_speed,
    MAX(max_speed) AS max_speed,
    MIN(min_speed) AS min_speed,
    AVG(avg_altitude) AS avg_altitude,
    MAX(max_altitude) AS max_altitude,
    MIN(min_altitude) AS min_altitude,
    COUNT(*) AS minute_count
FROM iceberg.radar.track_aggregation
GROUP BY flightId, callsign, airline, DATE(window_start);