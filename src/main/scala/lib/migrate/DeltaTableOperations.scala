package lib.migrate

import org.apache.spark.sql.SparkSession

object DeltaTableOperations {

  /** Resolve UC table storage location via DESCRIBE DETAIL (Approach 1 external). */
  def fetchTablePathByName(spark: SparkSession, tableFqn: String): String = {
    val row = spark.sql(s"DESCRIBE DETAIL $tableFqn").select("location").first()
    if (row == null || row.isNullAt(0)) {
      throw new IllegalStateException(s"UC did not return a location for $tableFqn")
    }
    row.getString(0)
  }


  final case class MergeClauseSpec(
      branch: String,
      condition: Option[String] = None,
      action: String = "updateAll",
      assignments: Map[String, String] = Map.empty
  )

  object MergeClauseSpec {
    val defaultUpsert: Seq[MergeClauseSpec] = Seq(
      MergeClauseSpec("matched", action = "updateAll"),
      MergeClauseSpec("notMatched", action = "insertAll")
    )
  }


  private def applyMergeClause(
      builder: io.delta.tables.DeltaMergeBuilder,
      spec: MergeClauseSpec
  ): io.delta.tables.DeltaMergeBuilder = {
    spec.branch match {
      case "matched" =>
        val step = spec.condition match {
          case Some(c) => builder.whenMatched(c)
          case None    => builder.whenMatched()
        }
        spec.action match {
          case "updateAll"  => step.updateAll()
          case "delete"     => step.delete()
          case "updateSet"  => step.updateExpr(spec.assignments)
          case other        => throw new IllegalArgumentException(s"Unknown matched action: $other")
        }
      case "notMatched" =>
        val step = spec.condition match {
          case Some(c) => builder.whenNotMatched(c)
          case None    => builder.whenNotMatched()
        }
        spec.action match {
          case "insertAll" => step.insertAll()
          case "insertSet" => step.insertExpr(spec.assignments)
          case other       => throw new IllegalArgumentException(s"Unknown notMatched action: $other")
        }
      case "notMatchedBySource" =>
        val step = spec.condition match {
          case Some(c) => builder.whenNotMatchedBySource(c)
          case None    => builder.whenNotMatchedBySource()
        }
        spec.action match {
          case "delete"    => step.delete()
          case "updateSet" => step.updateExpr(spec.assignments)
          case other       => throw new IllegalArgumentException(s"Unknown notMatchedBySource action: $other")
        }
      case other =>
        throw new IllegalArgumentException(s"Unknown merge branch: $other")
    }
  }


  /** MERGE when target is already a storage path (no UC FQN). */
  def mergeTablesForPath(
      spark: SparkSession,
      targetPath: String,
      source: org.apache.spark.sql.Dataset[_],
      condition: String,
      clauses: Seq[MergeClauseSpec] = MergeClauseSpec.defaultUpsert
  ): Unit = {
    val executed = clauses.foldLeft(
      io.delta.tables.DeltaTable
        .forPath(spark, targetPath)
        .as("target")
        .merge(source.toDF.as("source"), condition)
    ) { (builder, spec) =>
      applyMergeClause(builder, spec)
    }
    executed.execute()
  }


  /** MERGE via resolved gs:// path; clauses drive whenMatched / whenNotMatched / whenNotMatchedBySource. */
  def mergeTables(
      spark: SparkSession,
      targetFqn: String,
      source: org.apache.spark.sql.Dataset[_],
      condition: String,
      clauses: Seq[MergeClauseSpec] = MergeClauseSpec.defaultUpsert
  ): Unit = {
    val path = fetchTablePathByName(spark, targetFqn)
    mergeTablesForPath(spark, path, source, condition, clauses)
  }


  def mergeInto_1(spark: SparkSession, source: org.apache.spark.sql.Dataset[_], targetPath: String): Unit =
    mergeTablesForPath(
      spark,
      targetPath,
      source,
      "target.customerId = source.customerId",
      Seq(
      DeltaTableOperations.MergeClauseSpec("matched", None, "updateAll", Map.empty),
      DeltaTableOperations.MergeClauseSpec("notMatched", None, "insertAll", Map.empty)
    )
    )


  def optimizeTable(spark: SparkSession, targetFqn: String): Unit = {
    val path = fetchTablePathByName(spark, targetFqn)
    io.delta.tables.DeltaTable.forPath(spark, path).optimize().executeCompaction()
  }

}
