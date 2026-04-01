package com.atm.spark

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object ReportGenerator {
  
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ReportGenerator")
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.iceberg.type", "hadoop")
      .config("spark.sql.catalog.iceberg.warehouse", "s3a://iceberg/warehouse")
      .getOrCreate()
    
    import spark.implicits._
    
    val reportDate = args.length match {
      case 1 => args(0)
      case _ => java.time.LocalDate.now().minusDays(1).toString
    }
    
    println(s"Generating report for date: $reportDate")
    
    // 读取日聚合数据
    val dailyData = spark.read
      .format("iceberg")
      .load("iceberg.radar.daily_aggregation")
      .filter(col("stat_date") === reportDate)
    
    // 1. 航班运行统计报告
    val flightStats = dailyData.select(
      col("flightId"),
      col("callsign"),
      col("airline"),
      col("total_minutes"),
      col("daily_avg_speed"),
      col("daily_max_altitude"),
      col("avg_speed_range")
    ).orderBy(col("total_minutes").desc)
    
    flightStats.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(s"/tmp/reports/$reportDate/flight_stats")
    
    // 2. 航空公司运行统计
    val airlineStats = dailyData.groupBy("airline")
      .agg(
        count("flightId").as("total_flights"),
        sum("total_minutes").as("total_flying_minutes"),
        avg("daily_avg_speed").as("avg_speed"),
        avg("daily_avg_altitude").as("avg_altitude"),
        count(when($"avg_speed_range" === "HIGH", 1)).as("high_speed_flights")
      )
      .withColumn("report_date", lit(reportDate))
      .orderBy(col("total_flights").desc)
    
    airlineStats.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(s"/tmp/reports/$reportDate/airline_stats")
    
    // 3. 速度异常统计
    val anomalyData = spark.read
      .format("iceberg")
      .load("iceberg.radar.anomaly_alerts")
      .filter(to_date(from_unixtime(col("timestamp")/1000)) === reportDate)
    
    val anomalyStats = anomalyData.groupBy("flightId", "callsign")
      .agg(
        count("*").as("anomaly_count"),
        max("speedChange").as("max_speed_change")
      )
      .orderBy(col("anomaly_count").desc)
    
    anomalyStats.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(s"/tmp/reports/$reportDate/anomaly_stats")
    
    println(s"Report generation completed for date: $reportDate")
    println(s"- Flight stats: ${flightStats.count()} records")
    println(s"- Airline stats: ${airlineStats.count()} records")
    println(s"- Anomaly stats: ${anomalyStats.count()} records")
    
    spark.stop()
  }
}