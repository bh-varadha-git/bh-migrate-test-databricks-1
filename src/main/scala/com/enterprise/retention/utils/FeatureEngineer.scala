package com.enterprise.retention.utils

import org.apache.spark.sql.functions.udf

object FeatureEngineer {
  val calculateChurnScore = udf((logins: Int, dataUsage: Double, tickets: Int, mult: Double) => {
    val usageFactor = if (logins > 0) dataUsage / logins else 0.0
    val score = (tickets * 0.45) + (1.0 / (usageFactor + 0.1))
    score * mult
  })
}
