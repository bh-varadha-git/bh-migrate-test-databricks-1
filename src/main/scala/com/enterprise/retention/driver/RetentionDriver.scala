package com.enterprise.retention.driver
import lib.migrate.MigrationConfig
import lib.migrate.DeltaTableOperations

import org.apache.spark.sql.SparkSession
import io.delta.tables.DeltaTable
import com.enterprise.retention.model.{CustomerProfile, UsageMetrics, ChurnResult}
import com.enterprise.retention.traits.RetentionRules
import com.enterprise.retention.utils.FeatureEngineer
import org.apache.spark.sql.functions._

object RetentionDriver extends RetentionRules {
  def main(args: Array[String]): Unit = {
    val config = MigrationConfig.load()
    val spark = SparkSession.builder().config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "io.unitycatalog.spark.UCSingleCatalog").config("spark.sql.catalog.poc_catalog.uri", sys.env.getOrElse("POC_CATALOG_URI", "")).config("spark.sql.catalog.poc_catalog.token", sys.env.getOrElse("DATABRICKS_TOKEN", ""))
      .appName("RetentionDriver")
      .getOrCreate()
    import spark.implicits._

    val region = config.widgets.get("region")
    val mult = getMultiplier()
    val minScore = getMinChurnScore()
    val jdbcPassword = config.secrets.get("retention_scope.sql_password")

    // Read profile and metrics datasets using typed case classes
    val profiles = spark.read.json(config.path("paths.auto.1")).as[CustomerProfile]
    val metrics = spark.read.option("header", "true").option("inferSchema", "true").csv(config.path("paths.auto.2")).as[UsageMetrics]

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
    val deltaPath = config.path("paths.auto.3")
    val deltaTable = DeltaTable.forPath(spark, deltaPath)
    DeltaTableOperations.mergeInto_1(
      spark,
      churned,
      deltaPath
    )

    // SQL Optimize
    spark.sql(s"OPTIMIZE delta.`$deltaPath` ZORDER BY (customerId)")

    spark.stop()
  }
}