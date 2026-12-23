package co.catobyte.databricks.examples.claims

import co.catobyte.databricks.testkit.SparkSuite

class ClaimsPipelineTest extends SparkSuite {

  private def newPipeline(): ClaimsPipeline = {
    val schema = uniqueTable("claims_demo")
    spark.sql(s"CREATE DATABASE $schema")
    val pipeline = new ClaimsPipeline(spark, schema)
    pipeline.createTables()
    pipeline
  }

  private def gold(p: ClaimsPipeline) = spark.table(p.gold).selectExpr(
    "CAST(CAST(month AS DATE) AS STRING)", "canton", "claims", "paid_amount", "open_amount")

  test("first run: duplicates resolved, bad rows quarantined, gold by canton") {
    val p = newPipeline()
    SampleData.firstBatch(spark, p)
    val report = p.run("run-1")

    val quality = report.quality.get
    assert(quality.rows == 6 && quality.quarantinedRows == 2)
    assert(quality.violations == Map(
      "amount not negative" -> 1, "policyholder_id is required" -> 1, "currency is CHF" -> 1))
    assert(report.claimsInserted == 3)   // k1 (twice in the batch: latest kept), k2, k4
    assertRows(spark.table(p.silverClaims), "claim_id", "status")(Seq("k1", "review"), Seq("k2", "open"), Seq("k4", "open"))
    assert(spark.table(p.quarantine).count() == 2)

    assertRows(gold(p))(
      Seq("2026-01-01", "GE", 1L, 0.0, 800.0),
      Seq("2026-01-01", "VD", 1L, 0.0, 1200.0),
      Seq("2026-01-01", "ZH", 1L, 0.0, 300.0))
  }

  test("second run: only new events, deletes, late events ignored, canton at the time of the claim") {
    val p = newPipeline()
    SampleData.firstBatch(spark, p)
    p.run("run-1")
    SampleData.secondBatch(spark, p)
    val report = p.run("run-2")

    assert(report.quality.get.rows == 4)                 // the new events only
    assert(report.claimsInserted == 1 && report.claimsUpdated == 1 && report.claimsDeleted == 1)
    assert(report.policyholderVersions == 2)
    assertRows(spark.table(p.silverClaims), "claim_id", "status")(
      Seq("k1", "paid"), Seq("k4", "open"), Seq("k6", "open"))   // k4: the late 'rejected' did not win

    // Ana moved to Zurich on 1 February: her claims of February count for Zurich, not Vaud.
    assertRows(gold(p))(
      Seq("2026-01-01", "ZH", 1L, 0.0, 300.0),
      Seq("2026-02-01", "ZH", 2L, 1200.0, 450.0))
  }

  test("a run with nothing new changes nothing") {
    val p = newPipeline()
    SampleData.firstBatch(spark, p)
    p.run("run-1")
    val before = spark.table(p.dimPolicyholder).count()
    val report = p.run("run-2")

    assert(report.claimsBatch.isEmpty)
    assert(report.policyholderVersions == 0)
    assert(spark.table(p.dimPolicyholder).count() == before)
    assert(report.toString.contains("claims batch (table versions): nothing new"))
  }
}
