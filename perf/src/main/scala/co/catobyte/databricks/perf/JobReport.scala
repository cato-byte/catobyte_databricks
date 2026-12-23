package co.catobyte.databricks.perf

import scala.io.Source

import org.apache.spark.sql.{DataFrame, SparkSession}

/** Where the system tables are. Change them to read copies, or in tests. */
final case class SystemTables(
    jobRunTimeline: String = "system.lakeflow.job_run_timeline",
    jobs: String = "system.lakeflow.jobs",
    billingUsage: String = "system.billing.usage",
    listPrices: String = "system.billing.list_prices") {

  private val TableName = "[A-Za-z0-9_.`]+"
  Seq(jobRunTimeline, jobs, billingUsage, listPrices).foreach(t => require(t.matches(TableName), s"not a table name: $t"))

  private[perf] def placeholders: Map[String, String] = Map(
    "job_run_timeline" -> jobRunTimeline, "jobs" -> jobs,
    "billing_usage" -> billingUsage, "list_prices" -> listPrices)
}

/**
 * Job health and cost, from the Databricks system tables (`system.lakeflow`, `system.billing`).
 *
 * The queries are SQL files in this jar (`co/catobyte/databricks/perf/sql/`), so the same text
 * can feed a dashboard: [[JobReport.sql]] returns it with the table names filled in.
 *
 * Runs longer than an hour appear in `job_run_timeline` as several hourly slices: the queries
 * rebuild each run from its slices before measuring it.
 */
object JobReport {

  /** Per job, over the last `days`: runs, failures, median and 95th percentile duration, last run. */
  def durations(spark: SparkSession, days: Int = 30, tables: SystemTables = SystemTables()): DataFrame =
    spark.sql(sql("job_durations", tables, "days" -> days))

  /**
   * Jobs whose 95th percentile duration over the last `recentDays` is at least `minRatio` times
   * the one of the `baselineDays` before: a job getting slower, often because its data grew or
   * its tables need maintenance.
   */
  def regressions(
      spark: SparkSession,
      recentDays: Int = 7,
      baselineDays: Int = 30,
      minRatio: Double = 1.5,
      tables: SystemTables = SystemTables()): DataFrame =
    spark.sql(sql("job_regressions", tables,
      "recent_days" -> recentDays, "baseline_days" -> baselineDays, "min_ratio" -> minRatio))

  /** Per job, over the last `days`: DBUs used and their cost at list price. */
  def costs(spark: SparkSession, days: Int = 30, tables: SystemTables = SystemTables()): DataFrame =
    spark.sql(sql("job_costs", tables, "days" -> days))

  /** The SQL of a report, with its table names and numbers filled in. */
  def sql(report: String, tables: SystemTables, parameters: (String, AnyVal)*): String = {
    val resource = s"/co/catobyte/databricks/perf/sql/$report.sql"
    val stream = Option(getClass.getResourceAsStream(resource))
      .getOrElse(throw new IllegalArgumentException(s"no report named $report"))
    val text = try Source.fromInputStream(stream, "UTF-8").mkString finally stream.close()
    val values = tables.placeholders ++ parameters.map { case (k, v) => k -> v.toString }
    val filled = values.foldLeft(text) { case (sql, (key, value)) => sql.replace(s"{$key}", value) }
    val left = "\\{[a-z_]+\\}".r.findFirstIn(filled)
    require(left.isEmpty, s"report $report: no value for ${left.get}")
    filled
  }
}
