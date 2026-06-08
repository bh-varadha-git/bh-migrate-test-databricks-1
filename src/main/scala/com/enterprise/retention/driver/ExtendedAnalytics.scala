package com.enterprise.retention.driver
import lib.migrate.MigrationConfig

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import com.enterprise.retention.traits.RetentionRules
import com.enterprise.retention.model.{CustomerProfile, UsageMetrics}

object ExtendedAnalytics extends RetentionRules {
  def main(args: Array[String]): Unit = {
    val config = MigrationConfig.load()
    val spark = SparkSession.builder().config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .appName("ExtendedAnalytics")
      .getOrCreate()
    import spark.implicits._

    // Get Databricks widgets and secrets for enterprise integration
    val runMode = config.widgets.get("run_mode")
    val mult = getMultiplier()
    val minChurn = getMinChurnScore()
    val apiToken = config.secrets.get("retention_scope.external_api_token")

    // Input 1: Profiles
    val profiles = spark.read.json(config.path("paths.auto.1")).as[CustomerProfile]
    
    // Input 2: Metrics
    val metrics = spark.read.option("header", "true").option("inferSchema", "true").csv(config.path("paths.auto.2")).as[UsageMetrics]
    
    // Input 3: Subscriptions (Parquet input)
    val subs = spark.read.parquet(config.path("paths.auto.4"))

    // Join and cache to mimic enterprise optimization practices
    val baseData = profiles
      .join(metrics, "customerId")
      .join(subs, "customerId")
      .cache()

    // Complex windowing: Calculate rank within each region based on support ticket counts
    val windowSpec = Window.partitionBy($"region").orderBy($"supportTickets".desc, $"dataUsageGb".asc)
    
    val rankedData = baseData.withColumn("regional_rank", row_number().over(windowSpec))

    // Filter to capture only top high-risk accounts and write out first output
    val highRiskAlerts = rankedData
      .filter($"regional_rank" <= 3 && $"supportTickets" >= 3)
      .select($"customerId", $"name", $"region", $"supportTickets", $"dataUsageGb")

    // Output 1: Multiple outputs target 1 (Parquet)
    highRiskAlerts.write.mode("overwrite").parquet(config.path("paths.auto.5"))

    // Perform regional aggregation and write out second output
    val regionalSummary = rankedData
      .groupBy($"region")
      .agg(
        count($"customerId").as("total_customers"),
        avg($"supportTickets").as("avg_support_tickets"),
        sum($"dataUsageGb").as("total_data_gb")
      )

    // Output 2: Multiple outputs target 2 (JSON)
    regionalSummary.write.mode("overwrite").json(config.path("paths.auto.6"))

    spark.stop()
  }
}