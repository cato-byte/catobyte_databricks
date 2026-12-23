package co.catobyte.databricks.perf

import co.catobyte.databricks.testkit.SparkSuite

/** The reports run on local tables with the columns of the Databricks system tables they read. */
class JobReportTest extends SparkSuite {

  private lazy val tables = {
    val db = uniqueTable("sys")
    spark.sql(s"CREATE DATABASE $db")
    val t = SystemTables(s"$db.job_run_timeline", s"$db.jobs", s"$db.usage", s"$db.list_prices")

    spark.sql(s"""CREATE TABLE ${t.jobRunTimeline} (workspace_id STRING, job_id STRING, run_id STRING,
      period_start_time TIMESTAMP, period_end_time TIMESTAMP, result_state STRING) USING delta""")
    spark.sql(s"""CREATE TABLE ${t.jobs} (workspace_id STRING, job_id STRING, name STRING, change_time TIMESTAMP) USING delta""")
    spark.sql(s"""CREATE TABLE ${t.billingUsage} (workspace_id STRING, sku_name STRING, cloud STRING, usage_unit STRING,
      usage_date DATE, usage_end_time TIMESTAMP, usage_quantity DECIMAL(38,18), usage_metadata STRUCT<job_id: STRING>) USING delta""")
    spark.sql(s"""CREATE TABLE ${t.listPrices} (sku_name STRING, cloud STRING, usage_unit STRING, currency_code STRING,
      price_start_time TIMESTAMP, price_end_time TIMESTAMP, pricing STRUCT<`default`: DECIMAL(30,18)>) USING delta""")

    spark.sql(s"""INSERT INTO ${t.jobs} VALUES
      ('w', 'j1', 'claims_old_name', current_timestamp() - INTERVAL 90 DAYS),
      ('w', 'j1', 'claims_silver', current_timestamp() - INTERVAL 60 DAYS),
      ('w', 'j2', 'policies_gold', current_timestamp() - INTERVAL 60 DAYS)""")

    // j1: 10-minute runs for weeks, then 30-minute runs in the last days. One recent run lasts
    // 90 minutes and is stored as two hourly slices. j2: steady 5-minute runs, one failure.
    def run(job: String, id: String, daysAgo: Int, minutes: Int, state: String = "SUCCEEDED") =
      s"('w', '$job', '$id', current_timestamp() - INTERVAL $daysAgo DAYS, " +
        s"current_timestamp() - INTERVAL $daysAgo DAYS + INTERVAL $minutes MINUTES, '$state')"
    val baseline = (10 to 20).map(d => run("j1", s"a$d", d, 10))
    val recent = (1 to 3).map(d => run("j1", s"b$d", d, 30))
    val sliced = Seq(
      "('w', 'j1', 'b9', current_timestamp() - INTERVAL 2 DAYS, current_timestamp() - INTERVAL 2 DAYS + INTERVAL 60 MINUTES, NULL)",
      "('w', 'j1', 'b9', current_timestamp() - INTERVAL 2 DAYS + INTERVAL 60 MINUTES, current_timestamp() - INTERVAL 2 DAYS + INTERVAL 90 MINUTES, 'SUCCEEDED')")
    val steady = (1 to 20).map(d => run("j2", s"c$d", d, 5, if (d == 4) "FAILED" else "SUCCEEDED"))
    spark.sql(s"INSERT INTO ${t.jobRunTimeline} VALUES ${(baseline ++ recent ++ sliced ++ steady).mkString(", ")}")

    spark.sql(s"""INSERT INTO ${t.listPrices} VALUES
      ('JOBS_COMPUTE', 'AZURE', 'DBU', 'USD', current_timestamp() - INTERVAL 365 DAYS, current_timestamp() - INTERVAL 15 DAYS, named_struct('default', 0.15)),
      ('JOBS_COMPUTE', 'AZURE', 'DBU', 'USD', current_timestamp() - INTERVAL 15 DAYS, NULL, named_struct('default', 0.30))""")
    spark.sql(s"""INSERT INTO ${t.billingUsage} VALUES
      ('w', 'JOBS_COMPUTE', 'AZURE', 'DBU', current_date() - 20, current_timestamp() - INTERVAL 20 DAYS, 100, named_struct('job_id', 'j1')),
      ('w', 'JOBS_COMPUTE', 'AZURE', 'DBU', current_date() - 2,  current_timestamp() - INTERVAL 2 DAYS,  100, named_struct('job_id', 'j1')),
      ('w', 'JOBS_COMPUTE', 'AZURE', 'DBU', current_date() - 2,  current_timestamp() - INTERVAL 2 DAYS,  10,  named_struct('job_id', 'j2')),
      ('w', 'SQL_COMPUTE',  'AZURE', 'DBU', current_date() - 2,  current_timestamp() - INTERVAL 2 DAYS,  999, named_struct('job_id', CAST(NULL AS STRING)))""")
    t
  }

  test("durations: one row per job, a run split in hourly slices counted once, failures counted") {
    val report = JobReport.durations(spark, days = 30, tables = tables)
    val byJob = report.collect().map(r => r.getAs[String]("job_id") -> r).toMap

    assert(byJob("j1").getAs[String]("job_name") == "claims_silver")   // the latest name
    assert(byJob("j1").getAs[Long]("runs") == 15)
    assert(byJob("j1").getAs[Double]("p95_minutes") == 90.0)
    assert(byJob("j2").getAs[Long]("failed_runs") == 1)
    assert(byJob("j2").getAs[Double]("p50_minutes") == 5.0)
    assert(report.head().getAs[String]("job_id") == "j1")              // slowest first
  }

  test("regressions: a job three times slower than usual is reported, a steady one is not") {
    val report = JobReport.regressions(spark, recentDays = 7, baselineDays = 30, minRatio = 1.5, tables = tables)
    assertRows(report, "job_id", "baseline_p95_minutes")(Seq("j1", 10.0))
    assert(report.head().getAs[Double]("ratio") >= 3.0)
  }

  test("costs: DBUs priced at the list price valid at the time, jobs only") {
    val report = JobReport.costs(spark, days = 30, tables = tables)
    assertRows(report.selectExpr("job_id", "CAST(dbus AS DOUBLE)", "CAST(list_cost AS DOUBLE)", "currency"))(
      Seq("j1", 200.0, 45.0, "USD"),   // 100 DBU at 0.15, then 100 at 0.30
      Seq("j2", 10.0, 3.0, "USD"))
  }

  test("the SQL of a report can be taken as text for a dashboard, with every placeholder filled") {
    val sql = JobReport.sql("job_costs", SystemTables(), "days" -> 7)
    assert(sql.contains("FROM system.billing.usage u"))
    assert(sql.contains("INTERVAL 7 DAYS"))
    assertThrows[IllegalArgumentException](JobReport.sql("job_costs", SystemTables()))
    assertThrows[IllegalArgumentException](SystemTables(jobs = "x; DROP TABLE y"))
  }
}
