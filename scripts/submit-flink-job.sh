#!/bin/bash
# Flink 作业提交脚本

set -e

NAMESPACE="atm-platform"
JOB_NAME=${1:-"track-aggregator"}

# 获取 JobManager Pod
JOBMANAGER_POD=$(kubectl get pods -n $NAMESPACE -l component=jobmanager -o jsonpath='{.items[0].metadata.name}')

if [ -z "$JOBMANAGER_POD" ]; then
    echo "错误: 找不到 Flink JobManager Pod"
    echo "请先运行 ./scripts/deploy.sh"
    exit 1
fi

echo "Flink JobManager: $JOBMANAGER_POD"

case $JOB_NAME in
    "track-aggregator")
        echo "提交航迹聚合作业..."
        JAR_PATH="/opt/flink/usrlib/track-processing.jar"
        MAIN_CLASS="com.atm.flink.TrackAggregator"
        ;;
    "anomaly-detector")
        echo "提交异常检测作业..."
        JAR_PATH="/opt/flink/usrlib/anomaly-detector.jar"
        MAIN_CLASS="com.atm.flink.AnomalyDetector"
        ;;
    "device-monitor")
        echo "提交设备监控作业..."
        JAR_PATH="/opt/flink/usrlib/device-monitor.jar"
        MAIN_CLASS="com.atm.flink.DeviceMonitor"
        ;;
    *)
        echo "未知作业: $JOB_NAME"
        echo "可用作业: track-aggregator, anomaly-detector, device-monitor"
        exit 1
        ;;
esac

# 提交作业
kubectl exec -n $NAMESPACE $JOBMANAGER_POD -- \
    flink run -c $MAIN_CLASS $JAR_PATH

echo "作业提交完成"