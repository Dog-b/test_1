#!/usr/bin/env python3
"""
雷达航迹数据模拟器
模拟空管雷达航迹数据，发送到 Kafka
"""

import json
import random
import time
import argparse
import yaml
from datetime import datetime
from kafka import KafkaProducer, KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

class RadarTrackSimulator:
    def __init__(self, kafka_brokers, topic, config_file=None):
        self.brokers = kafka_brokers
        self.topic = topic
        self.producer = None
        self.running = False
        self.admin_client = None
        
        # 加载配置文件
        self._load_config(config_file)
        self._create_topic()
        self._init_producer()
        
    def _load_config(self, config_file):
        if config_file:
            try:
                with open(config_file, 'r', encoding='utf-8') as f:
                    config = yaml.safe_load(f)
                self.flights = config.get('flights', [])
                self.lat_min = config.get('area', {}).get('lat_min', 39.4)
                self.lat_max = config.get('area', {}).get('lat_max', 40.4)
                self.lng_min = config.get('area', {}).get('lng_min', 115.9)
                self.lng_max = config.get('area', {}).get('lng_max', 116.9)
            except Exception as e:
                print(f"Error loading config file: {e}")
                # 使用默认值
                self._set_defaults()
        else:
            self._set_defaults()
    
    def _set_defaults(self):
        self.flights = [
            {"flightId": "CA1234", "callsign": "Air China 1234", "airline": "Air China"},
            {"flightId": "MU5678", "callsign": "China Eastern 5678", "airline": "China Eastern"},
            {"flightId": "CZ9012", "callsign": "China Southern 9012", "airline": "China Southern"},
            {"flightId": "HU3456", "callsign": "Hainan Airlines 3456", "airline": "Hainan Airlines"},
            {"flightId": "ZH7890", "callsign": "Shenzhen Airlines 7890", "airline": "Shenzhen Airlines"},
        ]
        self.lat_min = 39.4
        self.lat_max = 40.4
        self.lng_min = 115.9
        self.lng_max = 116.9
    
    def _create_topic(self):
        try:
            self.admin_client = KafkaAdminClient(
                bootstrap_servers=self.brokers,
                client_id='topic_creator'
            )
            topic = NewTopic(
                name=self.topic,
                num_partitions=3,
                replication_factor=1
            )
            self.admin_client.create_topics([topic])
            print(f"Topic '{self.topic}' created")
        except TopicAlreadyExistsError:
            print(f"Topic '{self.topic}' already exists")
        except Exception as e:
            print(f"Error creating topic: {e}")
        finally:
            if self.admin_client:
                try:
                    self.admin_client.close()
                except Exception as e:
                    print(f"Error closing admin client: {e}")
    
    def _init_producer(self):
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.brokers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',
                retries=3,
                compression_type='gzip'
            )
        except Exception as e:
            print(f"Error initializing producer: {e}")
            raise
    
    def generate_track(self, flight):
        timestamp = int(time.time() * 1000)
        return {
            "trackId": f"TRK_{int(timestamp)}{random.randint(1000, 9999)}",
            "flightId": flight["flightId"],
            "callsign": flight["callsign"],
            "airline": flight["airline"],
            "timestamp": timestamp,
            "timestamp_str": datetime.fromtimestamp(timestamp/1000).isoformat(),
            "lat": round(random.uniform(self.lat_min, self.lat_max), 6),
            "lng": round(random.uniform(self.lng_min, self.lng_max), 6),
            "altitude": random.randint(3000, 12000),
            "speed": random.randint(400, 950),
            "heading": random.randint(0, 359),
            "radarId": f"RADAR_{random.randint(1, 10)}",
            "squawk": random.randint(1000, 7777),
            "vertical_rate": random.randint(-2000, 2000)
        }
    
    def run(self, rate, duration):
        if not self.producer:
            print("Producer not initialized, exiting")
            return
        
        start_time = time.time()
        count = 0
        self.running = True
        
        print(f"开始模拟，目标速率: {rate} 条/秒")
        
        last_time = start_time
        while self.running and (duration == 0 or (time.time() - start_time) < duration):
            current_time = time.time()
            elapsed = current_time - last_time
            
            # 计算应该发送的消息数
            expected_count = int(elapsed * rate)
            if expected_count > 0:
                for i in range(expected_count):
                    for flight in self.flights:
                        if not self.running:
                            break
                        track = self.generate_track(flight)
                        self.producer.send(self.topic, key=flight["flightId"], value=track)
                        count += 1
                last_time = current_time
            
            # 短暂休眠，避免 CPU 占用过高
            time.sleep(0.001)
        
        try:
            self.producer.flush()
            elapsed = time.time() - start_time
            print(f"完成，共发送 {count} 条，平均速率: {count/elapsed:.0f} 条/秒")
        except Exception as e:
            print(f"Error flushing producer: {e}")
    
    def stop(self):
        self.running = False
    
    def close(self):
        if self.producer:
            try:
                self.producer.close()
                print("Producer closed")
            except Exception as e:
                print(f"Error closing producer: {e}")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--rate', type=int, default=10000, help='每秒发送条数')
    parser.add_argument('--duration', type=int, default=0, help='运行时长(秒)，0为无限')
    parser.add_argument('--brokers', default='localhost:9092', help='Kafka brokers')
    parser.add_argument('--topic', default='radar-tracks', help='Kafka topic')
    parser.add_argument('--config', default=None, help='配置文件路径')
    args = parser.parse_args()
    
    try:
        simulator = RadarTrackSimulator(args.brokers.split(','), args.topic, args.config)
        try:
            simulator.run(args.rate, args.duration)
        except KeyboardInterrupt:
            print('\n用户中断')
        finally:
            simulator.close()
    except Exception as e:
        print(f"Error: {e}")
        exit(1)

if __name__ == "__main__":
    main()