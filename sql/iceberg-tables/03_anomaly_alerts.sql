-- 异常告警表 DDL
CREATE TABLE IF NOT EXISTS iceberg.radar.anomaly_alerts (
    alert_id STRING COMMENT '告警ID',
    flightId STRING COMMENT '航班号',
    callsign STRING COMMENT '呼号',
    timestamp BIGINT COMMENT '告警时间戳',
    alert_time TIMESTAMP(3) COMMENT '告警时间',
    alert_type STRING COMMENT '告警类型',
    current_speed INT COMMENT '当前速度',
    last_speed INT COMMENT '上次速度',
    speed_change INT COMMENT '速度变化量',
    alert_level STRING COMMENT '告警级别',
    message STRING COMMENT '告警消息',
    PRIMARY KEY (alert_id) NOT ENFORCED
) USING iceberg
COMMENT '雷达航迹异常告警表'
PARTITIONED BY (DATE(alert_time))
TBLPROPERTIES (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'snappy',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '5',
    'write.manifest-merge.enabled' = 'true',
    'write.parquet.row-group-size-bytes' = '134217728',
    'write.task.max-size' = '1073741824',
    'optimize.metadata-frequency' = '1'
);