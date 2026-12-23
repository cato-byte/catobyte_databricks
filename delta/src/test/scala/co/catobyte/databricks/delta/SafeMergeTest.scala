package co.catobyte.databricks.delta

import co.catobyte.databricks.testkit.SparkSuite

class SafeMergeTest extends SparkSuite {

  private def claimsTable(values: String = "('c1', 'open', 100.0), ('c2', 'open', 50.0)"): String = {
    val table = uniqueTable("claims")
    createTable(table, "claim_id STRING, status STRING, amount DOUBLE", values)
    table
  }

  test("inserts new keys and updates changed ones") {
    val table = claimsTable()
    val result = SafeMerge(table, Seq("claim_id"))
      .run(rows("claim_id, status, amount", "('c1', 'paid', 100.0), ('c3', 'open', 10.0)"))

    assert(result.inserted == 1 && result.updated == 1)
    assertRows(spark.table(table))(
      Seq("c1", "paid", 100.0), Seq("c2", "open", 50.0), Seq("c3", "open", 10.0))
  }

  test("several rows for one key: the latest by orderBy wins, instead of a MERGE failure") {
    val table = claimsTable()
    val source = rows("claim_id, status, amount, updated_at",
      "('c1', 'reviewed', 100.0, 1), ('c1', 'paid', 100.0, 3), ('c1', 'open', 100.0, 2)")
    val result = SafeMerge(table, Seq("claim_id"), orderBy = Some("updated_at")).run(source)

    assert(result.duplicatesDropped == 2)
    assertRows(spark.table(table).filter("claim_id = 'c1'"), "status")(Seq("paid"))
  }

  test("exact duplicates are dropped; different rows for one key without orderBy are refused") {
    val table = claimsTable()
    val exact = SafeMerge(table, Seq("claim_id"))
      .run(rows("claim_id, status, amount", "('c3', 'open', 1.0), ('c3', 'open', 1.0)"))
    assert(exact.duplicatesDropped == 1 && exact.inserted == 1)

    val error = intercept[AmbiguousSourceException] {
      SafeMerge(table, Seq("claim_id"))
        .run(rows("claim_id, status, amount", "('c4', 'open', 1.0), ('c4', 'paid', 1.0)"))
    }
    assert(error.getMessage.contains("c4"))
  }

  test("rows with a null key are refused: they would be inserted again at every run") {
    val table = claimsTable()
    val error = intercept[IllegalArgumentException] {
      SafeMerge(table, Seq("claim_id")).run(rows("claim_id, status, amount", "(NULL, 'open', 1.0)"))
    }
    assert(error.getMessage.contains("null key"))
  }

  test("unchanged rows are not rewritten, so merging the same data twice updates nothing") {
    val table = claimsTable()
    val source = rows("claim_id, status, amount", "('c1', 'open', 100.0), ('c2', 'open', 50.0)")
    val result = SafeMerge(table, Seq("claim_id")).run(source)
    assert(result.updated == 0 && result.inserted == 0)
  }

  test("a null value that becomes a value counts as a change") {
    val table = claimsTable("('c1', NULL, 100.0)")
    val result = SafeMerge(table, Seq("claim_id")).run(rows("claim_id, status, amount", "('c1', 'open', 100.0)"))
    assert(result.updated == 1)
  }

  test("deletes from a change feed delete the target row and are never inserted") {
    val table = claimsTable()
    val source = rows("claim_id, status, amount, op",
      "('c1', 'open', 100.0, 'D'), ('c9', 'open', 1.0, 'D'), ('c3', 'open', 5.0, 'I')")
    val result = SafeMerge(table, Seq("claim_id"), deleteWhen = Some("s.op = 'D'")).run(source)

    assert(result.deleted == 1 && result.inserted == 1)
    assertRows(spark.table(table), "claim_id")(Seq("c2"), Seq("c3"))
  }

  test("source columns the target does not have are ignored") {
    val table = claimsTable()
    SafeMerge(table, Seq("claim_id")).run(rows("claim_id, status, amount, _ingested_by", "('c5', 'open', 1.0, 'job')"))
    assert(spark.table(table).columns.toSeq == Seq("claim_id", "status", "amount"))
  }

  test("targetFilter restricts the rows the merge can touch") {
    val table = claimsTable()
    val result = SafeMerge(table, Seq("claim_id"), targetFilter = Some("t.status = 'closed'"))
      .run(rows("claim_id, status, amount", "('c1', 'paid', 100.0)"))
    // c1 is open, outside the filter: the merge cannot see it and inserts the row.
    assert(result.inserted == 1 && result.updated == 0)
  }

  test("ignoreOlder: a late event does not overwrite a newer state, nor delete it") {
    val table = uniqueTable("claims")
    createTable(table, "claim_id STRING, status STRING, event_time INT", "('c1', 'paid', 5), ('c2', 'open', 5)")
    val source = rows("claim_id, status, event_time, op", "('c1', 'review', 3, 'U'), ('c2', 'open', 4, 'D'), ('c2', 'closed', 9, 'U')")
    val merge = SafeMerge(table, Seq("claim_id"), orderBy = Some("event_time"), ignoreOlder = true, deleteWhen = Some("s.op = 'D'"))

    val result = merge.run(source)
    assert(result.updated == 1 && result.deleted == 0)
    assertRows(spark.table(table))(Seq("c1", "paid", 5), Seq("c2", "closed", 9))

    merge.run(rows("claim_id, status, event_time, op", "('c2', 'closed', 4, 'D')"))
    assert(spark.table(table).count() == 2)
  }
}
