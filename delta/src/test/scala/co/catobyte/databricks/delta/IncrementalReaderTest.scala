package co.catobyte.databricks.delta

import co.catobyte.databricks.testkit.SparkSuite

class IncrementalReaderTest extends SparkSuite {

  private def bronze(): String = {
    val table = uniqueTable("bronze_claims")
    createTable(table, "claim_id STRING, status STRING", "('c1', 'open'), ('c2', 'open')",
      properties = "delta.enableChangeDataFeed = true")
    table
  }

  private def reader(table: String) = IncrementalReader(table, consumer = "silver", checkpointTable = s"${table}_checkpoints")

  test("the first batch is the whole table; once committed, nothing is new") {
    val table = bronze()
    val r = reader(table)
    val first = r.read().get
    assert(first.isFirst)
    assertRows(first.changes, "claim_id", IncrementalReader.ChangeType)(Seq("c1", "insert"), Seq("c2", "insert"))

    r.commit(first)
    assert(r.read().isEmpty)
  }

  test("the next batch holds only the changes since the last commit") {
    val table = bronze()
    val r = reader(table)
    r.commit(r.read().get)

    spark.sql(s"UPDATE $table SET status = 'paid' WHERE claim_id = 'c1'")
    spark.sql(s"DELETE FROM $table WHERE claim_id = 'c2'")
    spark.sql(s"INSERT INTO $table VALUES ('c3', 'open')")

    val batch = r.read().get
    val latest = IncrementalReader.latestPerKey(batch.changes, Seq("claim_id"))
    assertRows(latest, "claim_id", "status", IncrementalReader.ChangeType)(
      Seq("c1", "paid", "update_postimage"), Seq("c2", "open", "delete"), Seq("c3", "open", "insert"))
  }

  test("a batch not committed is read again by the next run") {
    val table = bronze()
    val r = reader(table)
    r.commit(r.read().get)
    spark.sql(s"INSERT INTO $table VALUES ('c3', 'open')")

    val failedRun = r.read().get
    val nextRun = r.read().get
    assert(failedRun.fromVersion == nextRun.fromVersion && failedRun.toVersion == nextRun.toVersion)
  }

  test("two runs committing the same batch: the second one fails") {
    val table = bronze()
    val r = reader(table)
    r.commit(r.read().get)
    spark.sql(s"INSERT INTO $table VALUES ('c3', 'open')")
    val batch = r.read().get

    r.commit(batch)
    assertThrows[CheckpointConflictException](r.commit(batch))
  }

  test("a table without Change Data Feed gets a clear error with the fix") {
    val table = uniqueTable("no_cdf")
    createTable(table, "id INT", "(1)")
    val r = reader(table)
    r.commit(r.read().get)
    spark.sql(s"INSERT INTO $table VALUES (2)")

    val error = intercept[IllegalStateException](r.read())
    assert(error.getMessage.contains("delta.enableChangeDataFeed = true"))
  }

  test("change feed and SafeMerge together copy inserts, updates and deletes") {
    val source = bronze()
    val target = uniqueTable("silver_claims")
    createTable(target, "claim_id STRING, status STRING", "")
    val r = reader(source)

    def sync(): Unit = r.read().foreach { batch =>
      SafeMerge(target, Seq("claim_id"), deleteWhen = Some("s._change_type = 'delete'"))
        .run(IncrementalReader.latestPerKey(batch.changes, Seq("claim_id")))
      r.commit(batch)
    }

    sync()
    spark.sql(s"UPDATE $source SET status = 'paid' WHERE claim_id = 'c1'")
    spark.sql(s"DELETE FROM $source WHERE claim_id = 'c2'")
    sync()

    assertRows(spark.table(target))(Seq("c1", "paid"))
  }
}
