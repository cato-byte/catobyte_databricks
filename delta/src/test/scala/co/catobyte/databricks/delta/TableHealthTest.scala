package co.catobyte.databricks.delta

import java.time.{Duration, Instant}

import co.catobyte.databricks.testkit.SparkSuite

class TableHealthTest extends SparkSuite {

  private val smallTable = HealthThresholds(minFilesToCompact = 5)

  /** A table written in many small appends, as a streaming job or frequent batches would. */
  private def fragmented(): String = {
    val table = uniqueTable("events")
    createTable(table, "id INT, day STRING", "")
    (1 to 8).foreach(i => spark.sql(s"INSERT INTO $table VALUES ($i, '2026-01-0${i % 3 + 1}')"))
    table
  }

  test("many small files: OPTIMIZE is advised, and maintain compacts them") {
    val table = fragmented()
    val health = TableHealth.of(spark, table)
    assert(health.numFiles == 8)
    assert(health.advise(smallTable).map(_.kind).contains("OPTIMIZE"))

    val ran = TableHealth.maintain(spark, table, smallTable)
    assert(ran.map(_.kind) == Seq("OPTIMIZE"))
    val after = TableHealth.of(spark, table)
    assert(after.numFiles == 1)
    assert(after.lastOptimize.nonEmpty)
    assert(spark.table(table).count() == 8)
  }

  test("files removed and never vacuumed: VACUUM is advised") {
    val table = fragmented()
    spark.sql(s"OPTIMIZE $table")
    val health = TableHealth.of(spark, table)
    assert(health.filesRemovedSinceVacuum == 8)
    assert(health.advise(smallTable).map(_.kind).contains("VACUUM"))
  }

  test("a recent VACUUM is not advised again") {
    val health = TableHealth("t", 1, 1, Nil, Nil, None, deletionVectors = true, None,
      lastVacuum = Some(Instant.now().minus(Duration.ofDays(1))), filesRemovedSinceVacuum = 10)
    assert(health.advise().isEmpty)
  }

  test("small partitions: liquid clustering is advised, for a person to decide") {
    val table = uniqueTable("partitioned")
    spark.sql(s"CREATE TABLE $table (id INT, day STRING) USING delta PARTITIONED BY (day)")
    spark.sql(s"INSERT INTO $table VALUES (1, 'a'), (2, 'b'), (3, 'c')")

    val advice = TableHealth.of(spark, table).advise().find(_.kind == "LIQUID CLUSTERING").get
    assert(!advice.automatic)
    assert(advice.reason.startsWith("3 partitions"))
    assert(advice.sql.contains("CLUSTER BY (day)"))
  }

  test("deletion vectors off: enabling them is advised") {
    val table = uniqueTable("no_dv")
    createTable(table, "id INT", "(1)", properties = "'delta.enableDeletionVectors' = false")
    assert(TableHealth.of(spark, table).advise().map(_.kind).contains("DELETION VECTORS"))
  }
}
