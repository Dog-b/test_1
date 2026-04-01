package com.atm.spark

import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import java.time.LocalDate
import scala.util.Try

object DailyAggregation {
  
  private val logger = Logger.getLogger(getClass.getName)
  
  def main(args: Array[String]): Unit = {
    var spark: SparkSession = null
    
    try {
      // 解析命令行参数
      val targetDate = args.headOption match {
        case Some(dateStr) => Try(LocalDate.parse(dateStr)).getOrElse(LocalDate.now().minusDays(1))
        case None => LocalDate.now().minusDays(1)
      }
      
      // 读取配置
      val warehousePath = sys.env.getOrElse("ICEBERG_WAREHOUSE", "s3a://iceberg/warehouse")
      val catalogName = sys.env.getOrElse("ICEBERG_CATALOG", "iceberg")
      val inputTable = sys.env.getOrElse("INPUT_TABLE", "radar.track_aggregation")
      val outputTable = sys.env.getOrElse("OUTPUT_TABLE", "radar.daily_aggregation")
      
      // 创建Spark会话
      spark = SparkSession.builder()
        .appName("DailyAggregation")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(s"spark.sql.catalog.$catalogName", "org.apache.iceberg.spark.SparkCatalog")
        .config(s"spark.sql.catalog.$catalogName.type", "hadoop")
        .config(s"spark.sql.catalog.$catalogName.warehouse", warehousePath)
        .config("spark.executor.memory", "4g")
        .config("spark.executor.cores", "2")
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
      
      import spark.implicits._
      
      logger.info(s"Starting daily aggregation for date: $targetDate")
      
      // 检查输入表是否存在
      val inputTableFull = s"$catalogName.$inputTable"
      val inputTableExists = spark.catalog.tableExists(inputTableFull)
      
      if (!inputTableExists) {
        logger.error(s"Input table $inputTableFull does not exist")
        sys.exit(1)
      }
      
      // 读取航迹数据
      val tracks = spark.read
        .format("iceberg")
        .load(inputTableFull)
        .filter(col("window_start") >= targetDate.atStartOfDay())
        .filter(col("window_start") < targetDate.plusDays(1).atStartOfDay())
        .filter(col("flightId").isNotNull)
        .filter(col("record_count") > 0)
      
      // 检查数据是否存在
      val trackCount = tracks.count()
      if (trackCount == 0) {
        logger.warn(s"No data found for date: $targetDate")
        spark.stop()
        return
      }
      
      logger.info(s"Read $trackCount track records for date: $targetDate")
      
      // 按航班聚合日维度统计
      val dailyStats = tracks.groupBy("flightId", "callsign", "airline")
        .agg(
          count("record_count").as("total_minutes"),
          sum("record_count").as("total_records"),
          avg("avg_speed").as("daily_avg_speed"),
          max("max_speed").as("daily_max_speed"),
          min("min_speed").as("daily_min_speed"),
          avg("avg_altitude").as("daily_avg_altitude"),
          max("max_altitude").as("daily_max_altitude"),
          min("min_altitude").as("daily_min_altitude")
        )
        .withColumn("stat_date", lit(targetDate.toString))
        .withColumn("avg_speed_range", when($"daily_max_speed" - $"daily_min_speed" > 300, "HIGH")
          .when($"daily_max_speed" - $"daily_min_speed" > 150, "MEDIUM")
          .otherwise("LOW"))
        .na.fill("UNKNOWN", Seq("airline"))
      
      // 检查输出表是否存在，不存在则创建
      val outputTableFull = s"$catalogName.$outputTable"
      val outputTableExists = spark.catalog.tableExists(outputTableFull)
      
      if (!outputTableExists) {
        logger.info(s"Creating output table $outputTableFull")
        spark.sql(s"""
          CREATE TABLE IF NOT EXISTS $outputTableFull (
            flightId STRING,
            callsign STRING,
            airline STRING,
            total_minutes BIGINT,
            total_records BIGINT,
            daily_avg_speed DOUBLE,
            daily_max_speed INT,
            daily_min_speed INT,
            daily_avg_altitude DOUBLE,
            daily_max_altitude INT,
            daily_min_altitude INT,
            stat_date STRING,
            avg_speed_range STRING,
            PRIMARY KEY (flightId, stat_date) NOT ENFORCED
          ) PARTITIONED BY (stat_date)
          TBLPROPERTIES (
            'format-version' = '2',
            'write.metadata.delete-after-commit.enabled' = 'true',
            'write.metadata.previous-versions-max' = '5'
          )
        """)
      }
      
      // 写入日聚合结果表
      dailyStats.write
        .format("iceberg")
        .mode("append")
        .save(outputTableFull)
      
      val flightCount = dailyStats.count()
      logger.info(s"Daily aggregation completed for date: $targetDate")
      logger.info(s"Processed $flightCount flights")
      
    } catch {
      case e: Exception =>
        logger.error("Error executing daily aggregation", e)
        sys.exit(1)
    } finally {
      if (spark != null) {
        try {
          spark.stop()
          logger.info("Spark session stopped")
        } catch {
          case e: Exception =>
            logger.error("Error stopping Spark session", e)
        }
      }
    }
  }
}