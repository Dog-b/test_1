#!/bin/bash
# 一键部署脚本

set -e

NAMESPACE="atm-platform"
K8S_DIR="$(cd "$(dirname "$0")/../k8s" && pwd)"

echo "========================================"
echo "空管大数据平台一键部署"
echo "========================================"
echo "命名空间: $NAMESPACE"
echo "K8s目录: $K8S_DIR"
echo ""

# 检查 kubectl
if ! command -v kubectl &> /dev/null; then
    echo "错误: kubectl 未安装"
    exit 1
fi

# 创建命名空间
echo "[1/6] 创建命名空间..."
kubectl create namespace $NAMESPACE --dry-run=client -o yaml | kubectl apply -f -

# 部署 Zookeeper
echo "[2/6] 部署 Zookeeper..."
kubectl apply -f $K8S_DIR/kafka-cluster.yaml

echo "等待 Zookeeper 就绪..."
sleep 10
kubectl wait --for=condition=ready pod -l app=zookeeper -n $NAMESPACE --timeout=120s 2>/dev/null || true

# 部署 Kafka
echo "[3/6] 部署 Kafka..."
kubectl apply -f $K8S_DIR/kafka-cluster.yaml

echo "等待 Kafka 就绪..."
sleep 15
kubectl wait --for=condition=ready pod -l app=kafka -n $NAMESPACE --timeout=120s 2>/dev/null || true

# 部署 MinIO
echo "[4/6] 部署 MinIO..."
kubectl apply -f $K8S_DIR/minio.yaml

echo "等待 MinIO 就绪..."
sleep 5
kubectl wait --for=condition=ready pod -l app=minio -n $NAMESPACE --timeout=60s 2>/dev/null || true

# 部署 Iceberg Catalog
echo "[5/6] 部署 Iceberg Catalog..."
kubectl apply -f $K8S_DIR/iceberg-catalog.yaml

# 部署 Trino
echo "[6/6] 部署 Trino..."
kubectl apply -f $K8S_DIR/trino-cluster.yaml

# 部署 Flink
echo "[7/7] 部署 Flink..."
kubectl apply -f $K8S_DIR/flink-cluster.yaml

# 创建 jars 目录
mkdir -p /tmp/flink-jars

echo ""
echo "========================================"
echo "部署完成！"
echo "========================================"
echo ""
echo "部署状态:"
kubectl get pods -n $NAMESPACE
echo ""
echo "服务访问:"
echo "  Flink Web UI: kubectl port-forward -n $NAMESPACE svc/flink-jobmanager 8081:8081"
echo "  MinIO Console: kubectl port-forward -n $NAMESPACE svc/minio 9001:9001"
echo "  Trino: kubectl port-forward -n $NAMESPACE svc/trino-coordinator 8080:8080"
echo ""
echo "后续步骤:"
echo "  1. 编译 Flink 作业: cd flink-jobs/track-processing && mvn clean package"
echo "  2. 复制 jar 包: cp target/*.jar /tmp/flink-jars/"
echo "  3. 提交作业: ./scripts/submit-flink-job.sh track-aggregator"
echo "  4. 启动数据模拟器: python data-simulator/simulator.py --brokers kafka:9092 --rate 10000"