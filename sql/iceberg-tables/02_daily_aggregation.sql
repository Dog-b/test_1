-- 日聚合表 DDL
CREATE TABLE IF NOT EXISTS iceberg.radar.daily_aggregation (
    flightId STRING COMMENT '航班号',
    callsign STRING COMMENT '呼号',
    airline STRING COMMENT '航空公司',
    stat_date STRING COMMENT '统计日期',
    total_minutes BIGINT COMMENT '总飞行分钟数',
    total_records BIGINT COMMENT '总记录数',
    daily_avg_speed DOUBLE COMMENT '日均速度',
    daily_max_speed INT COMMENT '日最大速度',
    daily_min_speed INT COMMENT '日最小速度',
    daily_avg_altitude DOUBLE COMMENT '日均高度',
    daily_max_altitude INT COMMENT '日最大高度',
    daily_min_altitude INT COMMENT '日最小高度',
    avg_speed_range STRING COMMENT '速度波动范围(HIGH/MEDIUM/LOW)',
    PRIMARY KEY (flightId, stat_date) NOT ENFORCED
) USING iceberg
COMMENT '雷达航迹日维度聚合表'
PARTITIONED BY (stat_date)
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