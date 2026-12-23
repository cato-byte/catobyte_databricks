package co.catobyte.databricks.quality

import co.catobyte.databricks.testkit.SparkSuite
import org.apache.spark.sql.types._

class ContractTest extends SparkSuite {

  private val claims = Contract("claims",
    fields = Seq(
      Field("claim_id", StringType, required = true),
      Field("amount", DoubleType),
      Field("currency", StringType)),
    rules = Seq(
      Rule("positive amount", "amount > 0"),
      Rule("known currency", "currency IN ('CHF', 'EUR')", OnViolation.Warn)))

  private lazy val batch = rows("claim_id, amount, currency",
    "('c1', 100.0D, 'CHF'), ('c2', -5.0D, 'CHF'), (NULL, 10.0D, 'EUR'), ('c4', 20.0D, 'USD'), ('c5', NULL, 'EUR')")

  test("rows breaking a QUARANTINE rule are kept aside with the names of the rules they break") {
    val checked = claims.check(batch)

    assertRows(checked.valid, "claim_id")(Seq("c1"), Seq("c4"))
    assertRows(checked.quarantined, "claim_id", Contract.ViolationsColumn)(
      Seq("c2", Seq("positive amount")),
      Seq(null, Seq("claim_id is required")),
      Seq("c5", Seq("positive amount")))   // a null amount does not prove the amount is positive
  }

  test("the report counts rows per rule, warnings included, in one pass") {
    val report = claims.check(batch).report
    assert(report.rows == 5 && report.validRows == 2 && report.quarantinedRows == 3)
    assert(report.violations == Map("positive amount" -> 2, "claim_id is required" -> 1, "known currency" -> 1))
    assert(report.warnings(claims) == Map("known currency" -> 1))
  }

  test("a FAIL rule refuses the whole batch") {
    val strict = claims.copy(rules = claims.rules :+ Rule("no negative amount", "amount >= 0", OnViolation.Fail))
    val error = intercept[ContractViolation](strict.check(batch))
    // c2, and c5: a null amount does not prove the amount is not negative.
    assert(error.getMessage.contains("2 rows break 'no negative amount'"))
  }

  test("a missing column or a wrong type refuses the batch before reading the data") {
    val wrongType = rows("claim_id, amount, currency", "('c1', '100', 'CHF')")
    val error = intercept[ContractViolation](claims.check(wrongType.drop("currency")))
    assert(error.getMessage.contains("missing column currency"))
    assert(error.getMessage.contains("column amount is string, expected double"))
  }

  test("extra columns: kept and noted, dropped, or refused") {
    val withExtra = batch.selectExpr("*", "'crm' AS source_system")

    val kept = claims.check(withExtra)
    assert(kept.valid.columns.contains("source_system"))
    assert(kept.report.notes == Seq("kept columns not in the contract: source_system"))

    val dropped = claims.copy(extraColumns = ExtraColumns.Drop).check(withExtra)
    assert(dropped.valid.columns.toSeq == Seq("claim_id", "amount", "currency"))

    assertThrows[ContractViolation](claims.copy(extraColumns = ExtraColumns.Reject).check(withExtra))
  }

  test("a contract can be taken from an existing table's schema") {
    val table = uniqueTable("silver_claims")
    createTable(table, "claim_id STRING, amount DOUBLE, currency STRING", "")
    val contract = Contract.of("silver", spark.table(table).schema, required = Set("claim_id"))
    assert(contract.check(batch).report.quarantinedRows == 1)
  }

  test("quarantined rows are written as JSON with their violations, in one table for all contracts") {
    val table = uniqueTable("quarantine")
    val written = Quarantine.write(claims.check(batch), table, runId = "run-1")

    assert(written == 3)
    val stored = spark.table(table).filter("row LIKE '%c2%'").head()
    assert(stored.getAs[String]("contract") == "claims")
    assert(stored.getAs[String]("run_id") == "run-1")
    assert(stored.getAs[String]("row") == """{"claim_id":"c2","amount":-5.0,"currency":"CHF"}""")
    assert(stored.getAs[scala.collection.Seq[String]]("violations").toSeq == Seq("positive amount"))
  }
}
