#!/bin/bash
# 性能测试脚本

set -e

NAMESPACE="atm-platform"
TEST_DURATION=${1:-300}
TEST_RATE=${2:-10000}

echo "========================================"
echo "性能测试"
echo "========================================"
echo "测试时长: ${TEST_DURATION}秒"
echo "目标速率: ${TEST_RATE}条/秒"
echo ""

# 获取 Kafka 服务地址
KAFKA_SVC=$(kubectl get svc kafka -n $NAMESPACE -o jsonpath='{.spec.clusterIP}')
if [ -z "$KAFKA_SVC" ]; then
    echo "错误: 找不到 Kafka 服务"
    exit 1
fi

echo "Kafka 地址: $KAFKA_SVC:9092"
echo ""

# 启动数据模拟器
echo "启动数据模拟器..."
kubectl run performance-test -n $NAMESPACE \
    --image=python:3.9-slim \
    --restart=Never \
    --rm -it \
    -- /bin/bash -c "
pip install --quiet kafka-python
python -c '
from kafka import KafkaProducer
import json
import random
import time

brokers = [\"$KAFKA_SVC:9092\"]
topic = \"radar-tracks\"
rate = $TEST_RATE
duration = $TEST_DURATION

producer = KafkaProducer(
    bootstrap_servers=brokers,
    value_serializer=lambda v: json.dumps(v).encode(\"utf-8\")
)

flights = [\"CA1234\", \"MU5678\", \"CZ9012\", \"HU3456\", \"ZH7890\"]
interval = 1.0 / rate
start_time = time.time()
count = 0

print(f\"开始性能测试，目标速率: {rate}条/秒\")

while time.time() - start_time < duration:
    for flight in flights:
        track = {
            \"trackId\": f\"TRK_{int(time.time()*1000)}\",
            \"flightId\": flight,
            \"callsign\": flight,
            \"airline\": \"Test\",
            \"timestamp\": int(time.time()*1000),
            \"lat\": random.uniform(39.4, 40.4),
            \"lng\": random.uniform(115.9, 116.9),
            \"altitude\": random.randint(3000, 12000),
            \"speed\": random.randint(400, 950),
            \"heading\": random.randint(0, 359),
            \"radarId\": \"RADAR_1\"
        }
        producer.send(topic, value=track)
        count += 1
    time.sleep(interval)

producer.flush()
elapsed = time.time() - start_time
print(f\"测试完成: 发送 {count} 条，平均速率 {count/elapsed:.0f} 条/秒\")
'"

echo ""
echo "性能测试完成"