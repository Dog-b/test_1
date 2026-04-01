-- 设备状态表 DDL
CREATE TABLE IF NOT EXISTS iceberg.device.device_status (
    deviceId STRING COMMENT '设备ID',
    deviceName STRING COMMENT '设备名称',
    deviceType STRING COMMENT '设备类型',
    location STRING COMMENT '设备位置',
    timestamp BIGINT COMMENT '状态时间戳',
    status_time TIMESTAMP(3) COMMENT '状态时间',
    cpu_usage DOUBLE COMMENT 'CPU使用率',
    memory_usage DOUBLE COMMENT '内存使用率',
    disk_usage DOUBLE COMMENT '磁盘使用率',
    status STRING COMMENT '运行状态',
    is_alert BOOLEAN COMMENT '是否告警',
    PRIMARY KEY (deviceId, status_time) NOT ENFORCED
) USING iceberg
COMMENT '设备状态监控表'
PARTITIONED BY (DATE(status_time))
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