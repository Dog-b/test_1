package com.atm.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Properties;

public class AnomalyDetector {
    
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static int SPEED_CHANGE_THRESHOLD;
    
    public static void main(String[] args) {
        StreamExecutionEnvironment env = null;
        try {
            env = StreamExecutionEnvironment.getExecutionEnvironment();
            
            // 配置检查点
            env.enableCheckpointing(30000);
            env.getCheckpointConfig().setMinPauseBetweenCheckpoints(15000);
            env.getCheckpointConfig().setCheckpointTimeout(60000);
            
            // 读取配置
            String brokers = System.getenv().getOrDefault("KAFKA_BROKERS", "kafka:9092");
            String topic = System.getenv().getOrDefault("KAFKA_TOPIC", "radar-tracks");
            String alertTopic = System.getenv().getOrDefault("KAFKA_ALERT_TOPIC", "anomaly-alerts");
            SPEED_CHANGE_THRESHOLD = Integer.parseInt(System.getenv().getOrDefault("SPEED_CHANGE_THRESHOLD", "200"));
            
            // 配置Kafka源
            KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics(topic)
                .setGroupId("flink-anomaly-detector")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
            
            // 读取Kafka数据，设置水印策略
            DataStream<TrackData> trackStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                    .withIdleness(Duration.ofMinutes(1)),
                "Kafka Source"
            ).map(json -> {
                try {
                    return TrackData.fromJson(json);
                } catch (Exception e) {
                    System.err.println("Error parsing JSON: " + e.getMessage());
                    return null;
                }
            }).filter(data -> data != null);
            
            // 检测异常
            DataStream<Alert> alertStream = trackStream
                .keyBy(TrackData::getFlightId)
                .process(new SpeedAnomalyDetector());
            
            // 配置Kafka sink
            Properties sinkProperties = new Properties();
            sinkProperties.setProperty("bootstrap.servers", brokers);
            
            KafkaSink<Alert> kafkaSink = KafkaSink.<Alert>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                    .setTopic(alertTopic)
                    .setValueSerializationSchema((alert, context) -> {
                        try {
                            return objectMapper.writeValueAsBytes(alert);
                        } catch (Exception e) {
                            throw new RuntimeException("Error serializing alert", e);
                        }
                    })
                    .build())
                .build();
            
            // 输出到Kafka
            alertStream.sinkTo(kafkaSink);
            
            // 同时打印到控制台（可选）
            alertStream.print();
            
            env.execute("Anomaly Detector Job");
        } catch (Exception e) {
            System.err.println("Error executing AnomalyDetector job: " + e.getMessage());
            e.printStackTrace();
            if (env != null) {
                env.close();
            }
            System.exit(1);
        }
    }
    
    public static class SpeedAnomalyDetector extends KeyedProcessFunction<String, TrackData, Alert> {
        private transient ValueState<TrackData> lastTrackState;
        private transient Counter alertCounter;
        
        @Override
        public void open(Configuration parameters) {
            ValueStateDescriptor<TrackData> descriptor = 
                new ValueStateDescriptor<>("lastTrack", TrackData.class);
            lastTrackState = getRuntimeContext().getState(descriptor);
            
            // 注册监控指标
            alertCounter = getRuntimeContext().getMetricGroup().counter("anomalyAlerts");
        }
        
        @Override
        public void processElement(TrackData current, Context ctx, Collector<Alert> out) throws Exception {
            TrackData last = lastTrackState.value();
            
            if (last != null) {
                // 检查时间差，避免处理过期数据
                long timeDiff = current.getTimestamp() - last.getTimestamp();
                if (timeDiff > 0 && timeDiff < 3600000) { // 1小时内的数据
                    int speedChange = Math.abs(current.getSpeed() - last.getSpeed());
                    if (speedChange > SPEED_CHANGE_THRESHOLD) {
                        Alert alert = new Alert(
                            current.getFlightId(),
                            current.getCallsign(),
                            current.getTimestamp(),
                            current.getSpeed(),
                            last.getSpeed(),
                            speedChange
                        );
                        out.collect(alert);
                        alertCounter.inc();
                    }
                }
            }
            lastTrackState.update(current);
        }
    }
    
    public static class TrackData {
        private String flightId;
        private String callsign;
        private String airline;
        private long timestamp;
        private double lat;
        private double lng;
        private int altitude;
        private int speed;
        private int heading;
        
        public static TrackData fromJson(String json) throws Exception {
            JsonNode root = objectMapper.readTree(json);
            TrackData data = new TrackData();
            data.flightId = root.path("flightId").asText();
            data.callsign = root.path("callsign").asText();
            data.airline = root.path("airline").asText();
            data.timestamp = root.path("timestamp").asLong();
            data.lat = root.path("lat").asDouble();
            data.lng = root.path("lng").asDouble();
            data.altitude = root.path("altitude").asInt();
            data.speed = root.path("speed").asInt();
            data.heading = root.path("heading").asInt();
            return data;
        }
        
        public String getFlightId() { return flightId; }
        public String getCallsign() { return callsign; }
        public long getTimestamp() { return timestamp; }
        public int getSpeed() { return speed; }
        public int getAltitude() { return altitude; }
    }
    
    public static class Alert {
        private String flightId;
        private String callsign;
        private long timestamp;
        private int currentSpeed;
        private int lastSpeed;
        private int speedChange;
        
        public Alert(String flightId, String callsign, long timestamp, 
                     int currentSpeed, int lastSpeed, int speedChange) {
            this.flightId = flightId;
            this.callsign = callsign;
            this.timestamp = timestamp;
            this.currentSpeed = currentSpeed;
            this.lastSpeed = lastSpeed;
            this.speedChange = speedChange;
        }
        
        @Override
        public String toString() {
            return String.format("Alert{flightId='%s', speedChange=%d}", flightId, speedChange);
        }
    }
}