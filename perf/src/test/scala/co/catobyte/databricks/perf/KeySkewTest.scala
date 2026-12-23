package co.catobyte.databricks.perf

import co.catobyte.databricks.testkit.SparkSuite

class KeySkewTest extends SparkSuite {

  test("one key holding most rows is reported as skewed, with the key") {
    val df = spark.range(0, 1000).selectExpr("CASE WHEN id < 600 THEN 'broker-1' ELSE concat('broker-', id % 40) END AS broker")
    val report = KeySkew.of(df, Seq("broker"))

    assert(report.rows == 1000)
    assert(report.topKeys.head._1 == "broker-1")
    assert(report.maxShare > 0.6)
    assert(report.isSkewed())
    assert(report.advice.startsWith("key broker-1 holds"))
  }

  test("evenly spread keys are not skewed") {
    val report = KeySkew.of(spark.range(0, 1000).selectExpr("id % 50 AS k", "id % 2 AS j"), Seq("k", "j"))
    assert(report.distinctKeys == 50)
    assert(!report.isSkewed())
    assert(report.advice == "no significant skew")
  }
}
