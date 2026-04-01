#!/bin/bash
# 数据质量检查脚本

set -e

NAMESPACE="atm-platform"
CHECK_DATE=${1:-$(date -d "yesterday" +%Y-%m-%d)}

echo "========================================"
echo "数据质量检查"
echo "========================================"
echo "检查日期: $CHECK_DATE"
echo ""

# 获取 Trino 服务地址
TRINO_SVC=$(kubectl get svc trino-coordinator -n $NAMESPACE -o jsonpath='{.spec.clusterIP}')
if [ -z "$TRINO_SVC" ]; then
    echo "错误: 找不到 Trino 服务"
    exit 1
fi

echo "Trino 地址: $TRINO_SVC:8080"
echo ""

# 检查航迹数据完整性
echo "[1/4] 检查航迹数据完整性..."
kubectl run quality-check -n $NAMESPACE \
    --image=trinodb/trino:432 \
    --restart=Never \
    --rm -it \
    -- /bin/bash -c "
trino --server trino-coordinator:8080 --catalog iceberg --schema radar \
    --execute \"
SELECT 
    'track_aggregation' AS table_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT flightId) AS unique_flights,
    MIN(window_start) AS min_date,
    MAX(window_start) AS max_date
FROM track_aggregation
WHERE DATE(window_start) = '$CHECK_DATE'
\""

# 检查空值率
echo ""
echo "[2/4] 检查字段空值率..."
kubectl run quality-check -n $NAMESPACE \
    --image=trinodb/trino:432 \
    --restart=Never \
    --rm -it \
    -- /bin/bash -c "
trino --server trino-coordinator:8080 --catalog iceberg --schema radar \
    --execute \"
SELECT 
    COUNT(*) AS total,
    COUNT(CASE WHEN flightId IS NULL THEN 1 END) AS null_flightId,
    COUNT(CASE WHEN callsign IS NULL THEN 1 END) AS null_callsign,
    COUNT(CASE WHEN avg_speed IS NULL THEN 1 END) AS null_avg_speed
FROM track_aggregation
WHERE DATE(window_start) = '$CHECK_DATE'
\""

# 检查数据量变化
echo ""
echo "[3/4] 检查数据量变化趋势..."
kubectl run quality-check -n $NAMESPACE \
    --image=trinodb/trino:432 \
    --restart=Never \
    --rm -it \
    -- /bin/bash -c "
trino --server trino-coordinator:8080 --catalog iceberg --schema radar \
    --execute \"
SELECT 
    DATE(window_start) AS date,
    COUNT(*) AS record_count,
    COUNT(DISTINCT flightId) AS flight_count
FROM track_aggregation
WHERE DATE(window_start) >= DATE_ADD('day', -7, CURRENT_DATE)
GROUP BY DATE(window_start)
ORDER BY date DESC
\""

# 检查异常告警
echo ""
echo "[4/4] 检查异常告警..."
kubectl run quality-check -n $NAMESPACE \
    --image=trinodb/trino:432 \
    --restart=Never \
    --rm -it \
    -- /bin/bash -c "
trino --server trino-coordinator:8080 --catalog iceberg --schema radar \
    --execute \"
SELECT 
    COUNT(*) AS anomaly_count,
    COUNT(DISTINCT flightId) AS affected_flights
FROM anomaly_alerts
WHERE DATE(alert_time) = '$CHECK_DATE'
\""

echo ""
echo "数据质量检查完成"