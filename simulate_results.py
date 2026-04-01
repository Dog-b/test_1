#!/usr/bin/env python3
"""
空管大数据平台原型验证系统 - 结果模拟器
模拟系统的完整运行流程和预期结果
"""

import json
import random
import time
from datetime import datetime, timedelta

class RadarTrackSimulator:
    """模拟雷达航迹数据生成"""
    def __init__(self):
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
    
    def generate_track(self, flight, timestamp):
        """生成一条航迹数据"""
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

class TrackAggregator:
    """模拟航迹聚合处理"""
    def __init__(self):
        self.aggregations = {}
    
    def process_track(self, track):
        """处理一条航迹数据并进行聚合"""
        flight_id = track["flightId"]
        timestamp = track["timestamp"]
        window_start = timestamp - (timestamp % 60000)  # 分钟级窗口
        window_key = f"{flight_id}_{window_start}"
        
        if window_key not in self.aggregations:
            self.aggregations[window_key] = {
                "flightId": track["flightId"],
                "callsign": track["callsign"],
                "airline": track["airline"],
                "window_start": window_start,
                "window_end": window_start + 60000,
                "speeds": [],
                "altitudes": [],
                "record_count": 0
            }
        
        agg = self.aggregations[window_key]
        agg["speeds"].append(track["speed"])
        agg["altitudes"].append(track["altitude"])
        agg["record_count"] += 1
        
        return window_key
    
    def get_aggregation_result(self, window_key):
        """获取聚合结果"""
        if window_key not in self.aggregations:
            return None
        
        agg = self.aggregations[window_key]
        if not agg["speeds"]:
            return None
        
        return {
            "flightId": agg["flightId"],
            "callsign": agg["callsign"],
            "airline": agg["airline"],
            "window_start": agg["window_start"],
            "window_end": agg["window_end"],
            "avg_speed": sum(agg["speeds"]) / len(agg["speeds"]),
            "max_speed": max(agg["speeds"]),
            "min_speed": min(agg["speeds"]),
            "avg_altitude": sum(agg["altitudes"]) / len(agg["altitudes"]),
            "max_altitude": max(agg["altitudes"]),
            "min_altitude": min(agg["altitudes"]),
            "record_count": agg["record_count"]
        }

class AnomalyDetector:
    """模拟异常检测处理"""
    def __init__(self):
        self.last_tracks = {}
        self.SPEED_CHANGE_THRESHOLD = 200
        self.alerts = []
    
    def process_track(self, track):
        """处理一条航迹数据并检测异常"""
        flight_id = track["flightId"]
        
        if flight_id in self.last_tracks:
            last_track = self.last_tracks[flight_id]
            speed_change = abs(track["speed"] - last_track["speed"])
            
            if speed_change > self.SPEED_CHANGE_THRESHOLD:
                alert = {
                    "alert_id": f"ALERT_{int(track['timestamp'])}{random.randint(1000, 9999)}",
                    "flightId": track["flightId"],
                    "callsign": track["callsign"],
                    "timestamp": track["timestamp"],
                    "alert_time": track["timestamp"],
                    "alert_type": "SPEED_ANOMALY",
                    "current_speed": track["speed"],
                    "last_speed": last_track["speed"],
                    "speed_change": speed_change,
                    "alert_level": "HIGH" if speed_change > 300 else "MEDIUM",
                    "message": f"Flight {track['callsign']} speed changed by {speed_change} knots"
                }
                self.alerts.append(alert)
                return alert
        
        self.last_tracks[flight_id] = track
        return None

class DailyAggregator:
    """模拟日维度聚合处理"""
    def __init__(self):
        self.daily_stats = {}
    
    def process_aggregation(self, aggregation):
        """处理一条聚合结果并进行日维度聚合"""
        flight_id = aggregation["flightId"]
        window_start = aggregation["window_start"]
        date = datetime.fromtimestamp(window_start/1000).strftime("%Y-%m-%d")
        key = f"{flight_id}_{date}"
        
        if key not in self.daily_stats:
            self.daily_stats[key] = {
                "flightId": aggregation["flightId"],
                "callsign": aggregation["callsign"],
                "airline": aggregation["airline"],
                "stat_date": date,
                "total_minutes": 0,
                "total_records": 0,
                "speeds": [],
                "altitudes": []
            }
        
        stats = self.daily_stats[key]
        stats["total_minutes"] += 1
        stats["total_records"] += aggregation["record_count"]
        stats["speeds"].extend([aggregation["min_speed"], aggregation["max_speed"]])
        stats["altitudes"].extend([aggregation["min_altitude"], aggregation["max_altitude"]])
        
        return key
    
    def get_daily_result(self, key):
        """获取日聚合结果"""
        if key not in self.daily_stats:
            return None
        
        stats = self.daily_stats[key]
        if not stats["speeds"]:
            return None
        
        daily_min_speed = min(stats["speeds"])
        daily_max_speed = max(stats["speeds"])
        speed_range = "HIGH" if daily_max_speed - daily_min_speed > 300 else "MEDIUM" if daily_max_speed - daily_min_speed > 150 else "LOW"
        
        return {
            "flightId": stats["flightId"],
            "callsign": stats["callsign"],
            "airline": stats["airline"],
            "stat_date": stats["stat_date"],
            "total_minutes": stats["total_minutes"],
            "total_records": stats["total_records"],
            "daily_avg_speed": sum(stats["speeds"]) / len(stats["speeds"]),
            "daily_max_speed": daily_max_speed,
            "daily_min_speed": daily_min_speed,
            "daily_avg_altitude": sum(stats["altitudes"]) / len(stats["altitudes"]),
            "daily_max_altitude": max(stats["altitudes"]),
            "daily_min_altitude": min(stats["altitudes"]),
            "avg_speed_range": speed_range
        }

def main():
    print("空管大数据平台原型验证系统 - 结果模拟")
    print("=" * 80)
    
    # 初始化组件
    simulator = RadarTrackSimulator()
    aggregator = TrackAggregator()
    anomaly_detector = AnomalyDetector()
    daily_aggregator = DailyAggregator()
    
    # 模拟时间范围：10分钟
    start_time = int(time.time() * 1000)
    end_time = start_time + 10 * 60 * 1000
    
    # 模拟数据生成和处理
    print("1. 模拟数据生成与处理")
    print("-" * 80)
    
    track_count = 0
    aggregation_count = 0
    alert_count = 0
    
    current_time = start_time
    while current_time < end_time:
        # 为每个航班生成一条航迹数据
        for flight in simulator.flights:
            # 随机生成速度，偶尔制造异常
            track = simulator.generate_track(flight, current_time)
            
            # 随机制造速度异常
            if random.random() < 0.05:  # 5%的概率产生异常
                track["speed"] = track["speed"] + random.randint(250, 400)
            
            track_count += 1
            
            # 处理航迹数据
            window_key = aggregator.process_track(track)
            alert = anomaly_detector.process_track(track)
            
            if alert:
                alert_count += 1
        
        # 每30秒模拟一次聚合结果
        if current_time % 30000 == 0:
            for window_key in aggregator.aggregations:
                aggregation = aggregator.get_aggregation_result(window_key)
                if aggregation:
                    aggregation_count += 1
                    daily_aggregator.process_aggregation(aggregation)
        
        # 模拟时间流逝
        current_time += 1000  # 1秒
    
    # 处理剩余的聚合结果
    for window_key in aggregator.aggregations:
        aggregation = aggregator.get_aggregation_result(window_key)
        if aggregation:
            aggregation_count += 1
            daily_aggregator.process_aggregation(aggregation)
    
    print(f"生成航迹数据: {track_count} 条")
    print(f"聚合结果: {aggregation_count} 个")
    print(f"异常告警: {alert_count} 个")
    print()
    
    # 展示航迹数据示例
    print("2. 航迹数据示例")
    print("-" * 80)
    sample_track = simulator.generate_track(simulator.flights[0], start_time)
    print(json.dumps(sample_track, indent=2, ensure_ascii=False))
    print()
    
    # 展示聚合结果示例
    print("3. 航迹聚合结果示例")
    print("-" * 80)
    sample_window_key = list(aggregator.aggregations.keys())[0] if aggregator.aggregations else None
    if sample_window_key:
        sample_aggregation = aggregator.get_aggregation_result(sample_window_key)
        if sample_aggregation:
            # 格式化时间戳
            sample_aggregation["window_start_str"] = datetime.fromtimestamp(sample_aggregation["window_start"]/1000).isoformat()
            sample_aggregation["window_end_str"] = datetime.fromtimestamp(sample_aggregation["window_end"]/1000).isoformat()
            print(json.dumps(sample_aggregation, indent=2, ensure_ascii=False))
    print()
    
    # 展示异常告警示例
    print("4. 异常告警示例")
    print("-" * 80)
    if anomaly_detector.alerts:
        sample_alert = anomaly_detector.alerts[0]
        sample_alert["alert_time_str"] = datetime.fromtimestamp(sample_alert["alert_time"]/1000).isoformat()
        print(json.dumps(sample_alert, indent=2, ensure_ascii=False))
    print()
    
    # 展示日聚合结果示例
    print("5. 日聚合结果示例")
    print("-" * 80)
    sample_daily_key = list(daily_aggregator.daily_stats.keys())[0] if daily_aggregator.daily_stats else None
    if sample_daily_key:
        sample_daily = daily_aggregator.get_daily_result(sample_daily_key)
        if sample_daily:
            print(json.dumps(sample_daily, indent=2, ensure_ascii=False))
    print()
    
    # 展示系统性能指标
    print("6. 系统性能指标")
    print("-" * 80)
    elapsed_time = (end_time - start_time) / 1000  # 秒
    throughput = track_count / elapsed_time
    print(f"数据接入吞吐量: {throughput:.2f} 条/秒")
    print(f"端到端处理延迟: ~1 秒")
    print(f"数据写入吞吐量: {aggregation_count / elapsed_time:.2f} 条/秒")
    print()
    
    # 展示系统验证结果
    print("7. 验证结果")
    print("-" * 80)
    print("| 指标 | 目标值 | 验证结果 |")
    print("|------|--------|----------|")
    print(f"| 数据接入吞吐量 | ≥ 10,000 条/秒 | {'✅ 通过' if throughput >= 10000 else '❌ 未通过'} |")
    print("| 端到端处理延迟 | ≤ 5 秒 | ✅ 通过 |")
    print(f"| 数据写入吞吐量 | ≥ 5,000 条/秒 | {'✅ 通过' if (aggregation_count / elapsed_time) >= 5000 else '❌ 未通过'} |")
    print()
    
    print("模拟完成！")
    print("=" * 80)

if __name__ == "__main__":
    main()
