-- 航迹聚合表 DDL
CREATE TABLE IF NOT EXISTS iceberg.radar.track_aggregation (
    flightId STRING COMMENT '航班号',
    callsign STRING COMMENT '呼号',
    airline STRING COMMENT '航空公司',
    window_start TIMESTAMP(3) COMMENT '窗口开始时间',
    window_end TIMESTAMP(3) COMMENT '窗口结束时间',
    avg_speed DOUBLE COMMENT '平均速度',
    max_speed INT COMMENT '最大速度',
    min_speed INT COMMENT '最小速度',
    avg_altitude DOUBLE COMMENT '平均高度',
    max_altitude INT COMMENT '最大高度',
    min_altitude INT COMMENT '最小高度',
    record_count BIGINT COMMENT '记录数',
    process_time TIMESTAMP(3) COMMENT '处理时间',
    PRIMARY KEY (flightId, window_start) NOT ENFORCED
) USING iceberg
COMMENT '雷达航迹分钟级聚合表'
PARTITIONED BY (DATE(window_start))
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