package com.enterprise.retention.driver

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import com.enterprise.retention.traits.RetentionRules
import com.enterprise.retention.model.{CustomerProfile, UsageMetrics}

object ExtendedAnalytics extends RetentionRules {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ExtendedAnalytics")
      .getOrCreate()
    import spark.implicits._

    // Get Databricks widgets and secrets for enterprise integration
    val runMode = dbutils.widgets.get("run_mode")
    val mult = getMultiplier()
    val minChurn = getMinChurnScore()
    val apiToken = dbutils.secrets.get("retention_scope", "external_api_token")

    // Input 1: Profiles
    val profiles = spark.read.json("dbfs:/data/customer_profiles.json").as[CustomerProfile]
    
    // Input 2: Metrics
    val metrics = spark.read.option("header", "true").csv("dbfs:/data/usage_metrics.csv").as[UsageMetrics]
    
    // Input 3: Subscriptions (Parquet input)
    val subs = spark.read.parquet("dbfs:/data/subscription_info.parquet")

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
    highRiskAlerts.write.mode("overwrite").parquet("dbfs:/mnt/lake/high_risk_alerts")

    // Perform regional aggregation and write out second output
    val regionalSummary = rankedData
      .groupBy($"region")
      .agg(
        count($"customerId").as("total_customers"),
        avg($"supportTickets").as("avg_support_tickets"),
        sum($"dataUsageGb").as("total_data_gb")
      )

    // Output 2: Multiple outputs target 2 (JSON)
    regionalSummary.write.mode("overwrite").json("dbfs:/mnt/lake/regional_summary.json")

    spark.stop()
  }
}
