package com.enterprise.retention.model

case class CustomerProfile(customerId: String, name: String, email: String, region: String, active: Boolean)

case class UsageMetrics(customerId: String, logins: Int, dataUsageGb: Double, supportTickets: Int)

case class ChurnResult(customerId: String, score: Double, region: String, flag: String)
