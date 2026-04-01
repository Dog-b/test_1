package com.atm.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.time.Duration;
import java.util.Properties;

public class TrackAggregator {
    
    public static void main(String[] args) {
        StreamExecutionEnvironment env = null;
        try {
            env = StreamExecutionEnvironment.getExecutionEnvironment();
            StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
            
            // 配置检查点
            env.enableCheckpointing(60000);
            env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
            env.getCheckpointConfig().setCheckpointTimeout(120000);
            
            // 读取配置
            String brokers = System.getenv().getOrDefault("KAFKA_BROKERS", "kafka:9092");
            String topic = System.getenv().getOrDefault("KAFKA_TOPIC", "radar-tracks");
            String icebergCatalog = System.getenv().getOrDefault("ICEBERG_CATALOG", "iceberg");
            String warehousePath = System.getenv().getOrDefault("ICEBERG_WAREHOUSE", "s3a://iceberg/warehouse");
            
            // 配置Kafka源
            KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics(topic)
                .setGroupId("flink-track-aggregator")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
            
            // 读取Kafka数据，设置水印策略
            DataStream<String> rawStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                    .withIdleness(Duration.ofMinutes(1)),
                "Kafka Source"
            );
            
            // 创建临时视图，使用正确的列名
            tableEnv.createTemporaryView("raw_tracks", rawStream);
            
            // 配置Iceberg目录
            tableEnv.executeSql("CREATE CATALOG IF NOT EXISTS " + icebergCatalog + " WITH (" +
                "'type' = 'iceberg', " +
                "'warehouse' = '" + warehousePath + "' " +
                ")");
            
            // 创建Iceberg表
            String createSinkSql = 
                "CREATE TABLE IF NOT EXISTS " + icebergCatalog + ".radar.track_aggregation (\n" +
                "  flightId STRING,\n" +
                "  callsign STRING,\n" +
                "  airline STRING,\n" +
                "  window_start TIMESTAMP(3),\n" +
                "  window_end TIMESTAMP(3),\n" +
                "  avg_speed DOUBLE,\n" +
                "  max_speed INT,\n" +
                "  min_speed INT,\n" +
                "  avg_altitude DOUBLE,\n" +
                "  max_altitude INT,\n" +
                "  min_altitude INT,\n" +
                "  record_count BIGINT,\n" +
                "  PRIMARY KEY (flightId, window_start) NOT ENFORCED\n" +
                ") PARTITIONED BY (DATE(window_start))\n" +
                "WITH (\n" +
                "  'format-version' = '2',\n" +
                "  'write.metadata.delete-after-commit.enabled' = 'true',\n" +
                "  'write.metadata.previous-versions-max' = '5'\n" +
                ")";
            
            tableEnv.executeSql(createSinkSql);
            
            // 插入数据，使用正确的列名
            String insertSql = 
                "INSERT INTO " + icebergCatalog + ".radar.track_aggregation\n" +
                "SELECT\n" +
                "  JSON_VALUE(data, '$.flightId') AS flightId,\n" +
                "  JSON_VALUE(data, '$.callsign') AS callsign,\n" +
                "  JSON_VALUE(data, '$.airline') AS airline,\n" +
                "  TUMBLE_START(PROCTIME(), INTERVAL '1' MINUTE) AS window_start,\n" +
                "  TUMBLE_END(PROCTIME(), INTERVAL '1' MINUTE) AS window_end,\n" +
                "  AVG(CAST(JSON_VALUE(data, '$.speed') AS DOUBLE)) AS avg_speed,\n" +
                "  MAX(CAST(JSON_VALUE(data, '$.speed') AS INT)) AS max_speed,\n" +
                "  MIN(CAST(JSON_VALUE(data, '$.speed') AS INT)) AS min_speed,\n" +
                "  AVG(CAST(JSON_VALUE(data, '$.altitude') AS DOUBLE)) AS avg_altitude,\n" +
                "  MAX(CAST(JSON_VALUE(data, '$.altitude') AS INT)) AS max_altitude,\n" +
                "  MIN(CAST(JSON_VALUE(data, '$.altitude') AS INT)) AS min_altitude,\n" +
                "  COUNT(*) AS record_count\n" +
                "FROM raw_tracks\n" +
                "GROUP BY\n" +
                "  JSON_VALUE(data, '$.flightId'),\n" +
                "  JSON_VALUE(data, '$.callsign'),\n" +
                "  JSON_VALUE(data, '$.airline'),\n" +
                "  TUMBLE(PROCTIME(), INTERVAL '1' MINUTE)";
            
            tableEnv.executeSql(insertSql);
            
            env.execute("Track Aggregator Job");
        } catch (Exception e) {
            System.err.println("Error executing TrackAggregator job: " + e.getMessage());
            e.printStackTrace();
            if (env != null) {
                env.close();
            }
            System.exit(1);
        }
    }
}