package com.atm.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;

public class DeviceMonitor {
    
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(30000);
        
        String brokers = System.getenv().getOrDefault("KAFKA_BROKERS", "kafka:9092");
        String topic = System.getenv().getOrDefault("DEVICE_TOPIC", "device-status");
        
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
            .setBootstrapServers(brokers)
            .setTopics(topic)
            .setGroupId("flink-device-monitor")
            .setStartingOffsets(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();
        
        DataStream<DeviceData> deviceStream = env.fromSource(
            kafkaSource,
            WatermarkStrategy.noWatermarks(),
            "Kafka Source"
        ).map(json -> DeviceData.fromJson(json));
        
        deviceStream
            .keyBy(DeviceData::getDeviceId)
            .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
            .apply((key, window, values, out) -> {
                long count = 0;
                double avgCpu = 0;
                double avgMemory = 0;
                boolean hasAlert = false;
                
                for (DeviceData data : values) {
                    count++;
                    avgCpu += data.getCpuUsage();
                    avgMemory += data.getMemoryUsage();
                    if (data.getCpuUsage() > 80 || data.getMemoryUsage() > 85) {
                        hasAlert = true;
                    }
                }
                
                if (count > 0) {
                    avgCpu /= count;
                    avgMemory /= count;
                }
                
                DeviceStatus status = new DeviceStatus(
                    key,
                    window.getStart(),
                    window.getEnd(),
                    count,
                    avgCpu,
                    avgMemory,
                    hasAlert
                );
                out.collect(status);
            })
            .print();
        
        env.execute("Device Monitor Job");
    }
    
    public static class DeviceData {
        private String deviceId;
        private String deviceName;
        private long timestamp;
        private double cpuUsage;
        private double memoryUsage;
        private double diskUsage;
        private String status;
        private String location;
        
        public static DeviceData fromJson(String json) {
            DeviceData data = new DeviceData();
            data.deviceId = extract(json, "deviceId");
            data.deviceName = extract(json, "deviceName");
            data.timestamp = Long.parseLong(extract(json, "timestamp"));
            data.cpuUsage = Double.parseDouble(extract(json, "cpuUsage"));
            data.memoryUsage = Double.parseDouble(extract(json, "memoryUsage"));
            data.diskUsage = Double.parseDouble(extract(json, "diskUsage"));
            data.status = extract(json, "status");
            data.location = extract(json, "location");
            return data;
        }
        
        private static String extract(String json, String key) {
            String search = "\"" + key + "\":";
            int start = json.indexOf(search);
            if (start == -1) return "";
            start += search.length();
            while (start < json.length() && json.charAt(start) == ' ') start++;
            int end;
            if (json.charAt(start) == '"') {
                start++;
                end = json.indexOf('"', start);
            } else {
                end = start;
                while (end < json.length() && (Character.isDigit(json.charAt(end)) || 
                       json.charAt(end) == '.' || json.charAt(end) == '-')) end++;
            }
            return json.substring(start, end);
        }
        
        public String getDeviceId() { return deviceId; }
        public double getCpuUsage() { return cpuUsage; }
        public double getMemoryUsage() { return memoryUsage; }
    }
    
    public static class DeviceStatus {
        private String deviceId;
        private long windowStart;
        private long windowEnd;
        private long sampleCount;
        private double avgCpu;
        private double avgMemory;
        private boolean hasAlert;
        
        public DeviceStatus(String deviceId, long windowStart, long windowEnd,
                           long sampleCount, double avgCpu, double avgMemory, boolean hasAlert) {
            this.deviceId = deviceId;
            this.windowStart = windowStart;
            this.windowEnd = windowEnd;
            this.sampleCount = sampleCount;
            this.avgCpu = avgCpu;
            this.avgMemory = avgMemory;
            this.hasAlert = hasAlert;
        }
        
        @Override
        public String toString() {
            return String.format("DeviceStatus{deviceId='%s', avgCpu=%.1f%%, avgMemory=%.1f%%, alert=%s}",
                deviceId, avgCpu, avgMemory, hasAlert);
        }
    }
}