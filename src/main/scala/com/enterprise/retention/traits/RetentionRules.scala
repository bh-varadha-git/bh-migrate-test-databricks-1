package com.enterprise.retention.traits

trait RetentionRules {
  def getMultiplier(): Double = {
    // Nested widget retrieval inside trait
    dbutils.widgets.get("multiplier").toDouble
  }

  def getMinChurnScore(): Double = {
    // Nested widget retrieval inside trait
    dbutils.widgets.get("min_churn_score").toDouble
  }
}
