package co.catobyte.databricks.perf

import co.catobyte.databricks.testkit.SparkSuite

class PlanGuardTest extends SparkSuite {

  private lazy val claims = {
    val table = uniqueTable("claims")
    spark.sql(s"CREATE TABLE $table (claim_id STRING, policy_id STRING, amount DOUBLE, day STRING) " +
      "USING delta PARTITIONED BY (day)")
    spark.sql(s"INSERT INTO $table VALUES ('c1', 'p1', 10.0, '2026-01-01'), ('c2', 'p2', 20.0, '2026-01-02')")
    table
  }

  private lazy val policies = {
    val table = uniqueTable("policies")
    createTable(table, "policy_id STRING, product STRING", "('p1', 'car'), ('p2', 'home')")
    table
  }

  private def rules(df: org.apache.spark.sql.DataFrame) = PlanGuard.check(df).map(_.rule).toSet

  test("a well-formed query has no findings") {
    val df = spark.table(claims).filter("day = '2026-01-01'").join(spark.table(policies), "policy_id")
      .groupBy("product").sum("amount")
    assert(PlanGuard.check(df).isEmpty)
  }

  test("a join without condition is an error, and assertClean refuses it") {
    val df = spark.table(policies).as("a").join(spark.table(policies).as("b").hint("shuffle_replicate_nl"))
    val error = intercept[PlanViolation](PlanGuard.assertClean(df))
    assert(error.findings.map(_.rule) == Seq("cartesian product"))
  }

  test("a join on a range only is a nested loop join") {
    val df = spark.table(claims).filter("day = '2026-01-01'").as("c")
      .join(spark.table(policies).as("p"), org.apache.spark.sql.functions.expr("c.amount > length(p.product)"))
    assert(rules(df).contains("nested loop join"))
  }

  test("a partitioned table read without a partition filter is reported") {
    val findings = PlanGuard.check(spark.table(claims).filter("amount > 5"))
    assert(findings.map(_.rule) == Seq("full partition scan"))
    assert(findings.head.message.contains(claims))
  }

  test("a window without PARTITION BY sends every row to one task") {
    val df = spark.table(claims).filter("day = '2026-01-01'")
      .selectExpr("claim_id", "row_number() OVER (ORDER BY amount) AS rank")
    assert(rules(df).contains("single partition"))
  }

  test("too many shuffles are reported") {
    val df = spark.table(policies)
    val many = (1 to 4).foldLeft(df)((d, _) => d.groupBy("policy_id").count().join(df, "policy_id").drop("count"))
      .hint("no_broadcast")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    try assert(PlanGuard.check(many, Seq(PlanRules.ManyShuffles(max = 3))).map(_.rule) == Seq("many shuffles"))
    finally spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
  }

  test("Python UDFs are recognised in the plan text") {
    val plan = PlanView("Project [x]\n+- BatchEvalPython [score(x)]\n   +- Scan", Nil)
    assert(PlanGuard.check(plan, PlanRules.default).map(_.rule) == Seq("python udf"))
  }

  test("assertClean can fail on warnings too") {
    val df = spark.table(claims)
    PlanGuard.assertClean(df)   // a warning only
    assertThrows[PlanViolation](PlanGuard.assertClean(df, Severity.Warning))
  }
}
