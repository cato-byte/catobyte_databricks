package co.catobyte.databricks.examples.claims

import co.catobyte.databricks.delta.{IncrementalReader, SafeMerge, Scd2Merge, TableHealth}
import co.catobyte.databricks.perf.PlanGuard
import co.catobyte.databricks.quality.{Contract, Field, OnViolation, Quarantine, QualityReport, Rule}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DoubleType, StringType, TimestampType}

/** What one run did. */
final case class RunReport(
    claimsBatch: Option[(Long, Long)],
    quality: Option[QualityReport],
    claimsInserted: Long,
    claimsUpdated: Long,
    claimsDeleted: Long,
    policyholderVersions: Long,
    lateChanges: Long,
    goldRows: Long,
    maintenance: Seq[String]) {

  override def toString: String =
    Seq(
      s"claims batch (table versions): ${claimsBatch.fold("nothing new")(b => s"${b._1} to ${b._2}")}",
      s"quality: ${quality.fold("-")(q => s"${q.validRows} valid, ${q.quarantinedRows} quarantined ${q.violations}")}",
      s"silver claims: $claimsInserted inserted, $claimsUpdated updated, $claimsDeleted deleted",
      s"policyholders: $policyholderVersions new versions, $lateChanges late changes ignored",
      s"gold rows: $goldRows",
      s"maintenance: ${if (maintenance.isEmpty) "none" else maintenance.mkString(", ")}").mkString("\n")
}

/**
 * A medallion pipeline for insurance claims, built with the kit. All tables are in one schema:
 *
 * {{{
 * bronze_claims         raw claim events (Change Data Feed on), filled by ingestion
 * bronze_policyholders  raw policyholder extracts
 *   │
 *   ├─ silver_claims      latest state of each claim: incremental (CDF), contract checked, safe merge
 *   ├─ quarantine         rows that broke the contract, as JSON, with the rules they broke
 *   ├─ dim_policyholder   SCD type 2 on canton and risk class
 *   └─ gold_claims_by_canton  claims per month of their last event and canton, where the policyholder lived then
 * }}}
 *
 * Each step can run again after a failure without duplicating anything.
 */
final class ClaimsPipeline(spark: SparkSession, schema: String) {
  require(schema.matches("[A-Za-z0-9_]+(\\.[A-Za-z0-9_]+)?"), s"not a schema name: $schema")

  val bronzeClaims = s"$schema.bronze_claims"
  val bronzePolicyholders = s"$schema.bronze_policyholders"
  val silverClaims = s"$schema.silver_claims"
  val quarantine = s"$schema.quarantine"
  val dimPolicyholder = s"$schema.dim_policyholder"
  val gold = s"$schema.gold_claims_by_canton"
  val checkpoints = s"$schema.cdf_checkpoints"

  val claimsContract: Contract = Contract("claims",
    fields = Seq(
      Field("claim_id", StringType, required = true),
      Field("policyholder_id", StringType, required = true),
      Field("status", StringType),
      Field("amount", DoubleType),
      Field("currency", StringType),
      Field("event_time", TimestampType, required = true)),
    rules = Seq(
      Rule("amount not negative", "amount >= 0"),
      Rule("known status", "status IN ('open', 'review', 'paid', 'rejected')"),
      Rule("currency is CHF", "currency = 'CHF'", OnViolation.Warn)))

  def createTables(): Unit = {
    spark.sql(s"""CREATE TABLE IF NOT EXISTS $bronzeClaims (claim_id STRING, policyholder_id STRING, status STRING,
      amount DOUBLE, currency STRING, event_time TIMESTAMP, op STRING)
      USING delta TBLPROPERTIES (delta.enableChangeDataFeed = true)""")
    spark.sql(s"""CREATE TABLE IF NOT EXISTS $bronzePolicyholders (policyholder_id STRING, name STRING,
      canton STRING, risk_class STRING, updated_at TIMESTAMP) USING delta""")
    spark.sql(s"""CREATE TABLE IF NOT EXISTS $silverClaims (claim_id STRING, policyholder_id STRING, status STRING,
      amount DOUBLE, currency STRING, event_time TIMESTAMP)
      USING delta TBLPROPERTIES ('delta.enableDeletionVectors' = true)""")
  }

  def run(runId: String): RunReport = {
    createTables()
    val claims = loadSilverClaims(runId)
    val policyholders = Scd2Merge(dimPolicyholder, keys = Seq("policyholder_id"),
      tracked = Seq("canton", "risk_class"), effectiveFrom = "updated_at")
      .run(spark.table(bronzePolicyholders))
    val goldRows = writeGold()
    val maintenance = TableHealth.maintain(spark, silverClaims).map(_.kind)

    RunReport(
      claimsBatch = claims.map(c => (c._1, c._2)),
      quality = claims.map(_._3),
      claimsInserted = claims.fold(0L)(_._4.inserted),
      claimsUpdated = claims.fold(0L)(_._4.updated),
      claimsDeleted = claims.fold(0L)(_._4.deleted),
      policyholderVersions = policyholders.newVersions,
      lateChanges = policyholders.lateChanges,
      goldRows = goldRows,
      maintenance = maintenance)
  }

  /**
   * Bronze to silver, incrementally: only the claim events since the last run. Bronze is an event
   * log (op I, U or D); silver keeps the latest state of each claim, and a late event never
   * overwrites a newer one.
   */
  private def loadSilverClaims(runId: String) = {
    val reader = IncrementalReader(bronzeClaims, consumer = "silver_claims", checkpointTable = checkpoints)
    reader.read().map { batch =>
      val events = batch.changes
        .filter(col(IncrementalReader.ChangeType).isin("insert", "update_postimage"))
        .select(claimsContract.fields.map(f => col(f.name)) :+ col("op"): _*)
      val checked = claimsContract.check(events)
      Quarantine.write(checked, quarantine, runId)

      val merged = SafeMerge(silverClaims, keys = Seq("claim_id"), orderBy = Some("event_time"),
        ignoreOlder = true, deleteWhen = Some("s.op = 'D'")).run(checked.valid)
      reader.commit(batch)
      (batch.fromVersion, batch.toVersion, checked.report, merged)
    }
  }

  /** The gold table, rebuilt: claims per month and canton, the canton being where the policyholder lived at the time. */
  private def writeGold(): Long = {
    val claims = spark.table(silverClaims).as("c")
    val versions = spark.table(dimPolicyholder).as("p")
    val pointInTime = col("c.policyholder_id") === col("p.policyholder_id") &&
      col("c.event_time") >= col("p.valid_from") &&
      (col("p.valid_to").isNull || col("c.event_time") < col("p.valid_to"))

    val goldDf: DataFrame = claims.join(versions, pointInTime, "left")
      .groupBy(date_trunc("month", col("c.event_time")).as("month"), coalesce(col("p.canton"), lit("unknown")).as("canton"))
      .agg(
        count(lit(1)).as("claims"),
        sum(when(col("c.status") === "paid", col("c.amount")).otherwise(0.0)).as("paid_amount"),
        sum(when(col("c.status").isin("open", "review"), col("c.amount")).otherwise(0.0)).as("open_amount"))

    PlanGuard.assertClean(goldDf)   // no cartesian product reaches production
    goldDf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold)
    spark.table(gold).count()
  }
}

/**
 * The Databricks JAR task: `ClaimsPipeline <schema> [--seed]`. `--seed` first writes a sample batch
 * to the bronze tables, for a demo without ingestion.
 */
object ClaimsPipeline {
  def main(args: Array[String]): Unit = {
    require(args.nonEmpty, "usage: ClaimsPipeline <catalog.schema> [--seed]")
    val spark = SparkSession.builder().getOrCreate()
    val pipeline = new ClaimsPipeline(spark, args(0))
    if (args.contains("--seed")) {
      pipeline.createTables()
      SampleData.firstBatch(spark, pipeline)
    }
    println(pipeline.run(runId = java.util.UUID.randomUUID().toString))
  }
}
