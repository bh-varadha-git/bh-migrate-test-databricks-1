package com.enterprise.retention.driver

import org.apache.spark.sql.SparkSession
import io.delta.tables.DeltaTable
import com.enterprise.retention.model.{CustomerProfile, UsageMetrics, ChurnResult}
import com.enterprise.retention.traits.RetentionRules
import com.enterprise.retention.utils.FeatureEngineer
import org.apache.spark.sql.functions._

object RetentionDriver extends RetentionRules {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("RetentionDriver")
      .getOrCreate()
    import spark.implicits._

    val region = dbutils.widgets.get("region")
    val mult = getMultiplier()
    val minScore = getMinChurnScore()
    val jdbcPassword = dbutils.secrets.get("retention_scope", "sql_password")

    // Read profile and metrics datasets using typed case classes
    val profiles = spark.read.json("dbfs:/data/customer_profiles.json").as[CustomerProfile]
    val metrics = spark.read.option("header", "true").csv("dbfs:/data/usage_metrics.csv").as[UsageMetrics]

    val joined = profiles.join(metrics, "customerId")
    
    val scored = joined.withColumn(
      "score", 
      FeatureEngineer.calculateChurnScore($"logins", $"dataUsageGb", $"supportTickets", lit(mult))
    )

    val churned = scored.select(
      $"customerId",
      $"score",
      $"region",
      when($"score" >= minScore, lit("YES")).otherwise(lit("NO")).as("flag")
    ).as[ChurnResult]

    // Complex Delta Table MERGE operation
    val deltaPath = "dbfs:/mnt/lake/retention_profiles"
    val deltaTable = DeltaTable.forPath(spark, deltaPath)
    deltaTable.as("target")
      .merge(churned.as("source"), "target.customerId = source.customerId")
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute()

    // SQL Optimize
    spark.sql(s"OPTIMIZE delta.`$deltaPath` ZORDER BY (customerId)")

    spark.stop()
  }
}
