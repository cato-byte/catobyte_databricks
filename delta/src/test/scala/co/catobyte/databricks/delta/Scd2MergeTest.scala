package co.catobyte.databricks.delta

import co.catobyte.databricks.testkit.SparkSuite

class Scd2MergeTest extends SparkSuite {

  private val columns = "policyholder_id, name, canton, risk_class, updated_at"

  private def load(table: String, values: String): Scd2Result =
    Scd2Merge(table, keys = Seq("policyholder_id"), tracked = Seq("canton", "risk_class"), effectiveFrom = "updated_at")
      .run(rows(columns, values).selectExpr("policyholder_id", "name", "canton", "risk_class",
        "CAST(updated_at AS TIMESTAMP) AS updated_at"))

  private def versions(table: String) =
    collect(spark.table(table).selectExpr("policyholder_id", "canton", "name",
      "CAST(CAST(valid_from AS DATE) AS STRING)", "CAST(CAST(valid_to AS DATE) AS STRING)", "is_current"))

  private def firstLoad(): String = {
    val table = uniqueTable("dim_policyholder")
    load(table, "('p1', 'Ana', 'VD', 'A', '2026-01-01'), ('p2', 'Ben', 'GE', 'B', '2026-01-01')")
    table
  }

  test("first load: the table is created and each key gets one current version") {
    val table = firstLoad()
    assert(versions(table) == Seq(
      Seq("p1", "VD", "Ana", "2026-01-01", null, true),
      Seq("p2", "GE", "Ben", "2026-01-01", null, true)))
  }

  test("a tracked change closes the current version and opens a new one, in the same merge") {
    val table = firstLoad()
    val result = load(table, "('p1', 'Ana', 'ZH', 'A', '2026-03-01')")

    assert(result.newVersions == 1)
    assert(versions(table).filter(_.head == "p1") == Seq(
      Seq("p1", "VD", "Ana", "2026-01-01", "2026-03-01", false),
      Seq("p1", "ZH", "Ana", "2026-03-01", null, true)))
  }

  test("a change to an untracked column is written into the current version (type 1)") {
    val table = firstLoad()
    val result = load(table, "('p2', 'Benoît', 'GE', 'B', '2026-02-01')")

    assert(result.type1Updates == 1 && result.newVersions == 0)
    assert(versions(table).filter(_.head == "p2") == Seq(Seq("p2", "GE", "Benoît", "2026-01-01", null, true)))
  }

  test("a change dated before the current version is not applied, and is counted") {
    val table = firstLoad()
    load(table, "('p1', 'Ana', 'ZH', 'A', '2026-03-01')")
    val result = load(table, "('p1', 'Ana', 'BE', 'A', '2026-02-01')")

    assert(result.lateChanges == 1)
    assert(spark.table(table).filter("policyholder_id = 'p1' AND is_current").select("canton").head().getString(0) == "ZH")
  }

  test("loading the same source twice changes nothing") {
    val table = firstLoad()
    val result = load(table, "('p1', 'Ana', 'VD', 'A', '2026-01-01'), ('p2', 'Ben', 'GE', 'B', '2026-01-01')")
    assert(result.unchanged == 2 && result.newKeys == 0 && result.newVersions == 0)
    assert(spark.table(table).count() == 2)
  }

  test("several changes of one key in a batch: the latest is applied") {
    val table = firstLoad()
    val result = load(table, "('p3', 'Cy', 'TI', 'C', '2026-01-05'), ('p3', 'Cy', 'VS', 'C', '2026-01-09')")
    assert(result.newKeys == 1)
    assert(versions(table).filter(_.head == "p3") == Seq(Seq("p3", "VS", "Cy", "2026-01-09", null, true)))
  }
}
