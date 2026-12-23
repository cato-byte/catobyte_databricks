package co.catobyte.databricks.examples.claims

import org.apache.spark.sql.SparkSession

/** Small invented batches with the usual problems: duplicates, late events, bad rows, deletes. */
object SampleData {

  def firstBatch(spark: SparkSession, p: ClaimsPipeline): Unit = {
    spark.sql(s"""INSERT INTO ${p.bronzePolicyholders} VALUES
      ('h1', 'Ana Muster',   'VD', 'A', TIMESTAMP '2026-01-01 00:00:00'),
      ('h2', 'Ben Beispiel', 'GE', 'B', TIMESTAMP '2026-01-01 00:00:00'),
      ('h3', 'Cleo Exemple', 'ZH', 'A', TIMESTAMP '2026-01-01 00:00:00')""")
    spark.sql(s"""INSERT INTO ${p.bronzeClaims} VALUES
      ('k1', 'h1', 'open',   1200.0, 'CHF', TIMESTAMP '2026-01-10 09:00:00', 'I'),
      ('k1', 'h1', 'review', 1200.0, 'CHF', TIMESTAMP '2026-01-12 09:00:00', 'U'),
      ('k2', 'h2', 'open',    800.0, 'CHF', TIMESTAMP '2026-01-15 10:00:00', 'I'),
      ('k3', 'h3', 'open',    -50.0, 'CHF', TIMESTAMP '2026-01-16 11:00:00', 'I'),
      ('k4', 'h3', 'open',    300.0, 'EUR', TIMESTAMP '2026-01-20 14:00:00', 'I'),
      ('k5', NULL, 'open',    100.0, 'CHF', TIMESTAMP '2026-01-21 08:00:00', 'I')""")
  }

  def secondBatch(spark: SparkSession, p: ClaimsPipeline): Unit = {
    // Ana moves from Vaud to Zurich on 1 February; Cleo's risk class changes on 5 February.
    spark.sql(s"""INSERT INTO ${p.bronzePolicyholders} VALUES
      ('h1', 'Ana Muster',   'ZH', 'A', TIMESTAMP '2026-02-01 00:00:00'),
      ('h3', 'Cleo Exemple', 'ZH', 'B', TIMESTAMP '2026-02-05 00:00:00')""")
    spark.sql(s"""INSERT INTO ${p.bronzeClaims} VALUES
      ('k1', 'h1', 'paid',   1200.0, 'CHF', TIMESTAMP '2026-02-03 09:00:00', 'U'),
      ('k6', 'h1', 'open',    450.0, 'CHF', TIMESTAMP '2026-02-10 16:00:00', 'I'),
      ('k2', 'h2', 'open',    800.0, 'CHF', TIMESTAMP '2026-02-11 10:00:00', 'D'),
      ('k4', 'h3', 'rejected', 300.0, 'EUR', TIMESTAMP '2026-01-18 14:00:00', 'U')""")   // late: older than the stored event
  }
}
