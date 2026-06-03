package com.enterprise.retention.traits
import lib.migrate.MigrationConfig

trait RetentionRules {
  protected lazy val config: MigrationConfig = MigrationConfig.load()
  def getMultiplier(): Double = {
    // Nested widget retrieval inside trait
    config.widgets.get("multiplier").toDouble
  }

  def getMinChurnScore(): Double = {
    // Nested widget retrieval inside trait
    config.widgets.get("min_churn_score").toDouble
  }
}