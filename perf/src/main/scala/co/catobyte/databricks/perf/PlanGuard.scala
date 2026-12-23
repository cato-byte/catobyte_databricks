package co.catobyte.databricks.perf

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec

/** How serious a finding is. */
sealed abstract class Severity(val level: Int)
object Severity {
  case object Info extends Severity(0)
  case object Warning extends Severity(1)
  case object Error extends Severity(2)
}

final case class Finding(rule: String, severity: Severity, message: String)

/** The query plan is too costly to run: see the findings. */
final class PlanViolation(val findings: Seq[Finding])
    extends RuntimeException(findings.map(f => s"[${f.severity}] ${f.rule}: ${f.message}").mkString("\n"))

/** One table scan of a physical plan. */
final case class Scan(table: String, partitioned: Boolean, partitionFilters: Int, dataFilters: Int)

/** What the rules look at: the physical plan as text, and its file scans. */
final case class PlanView(text: String, scans: Seq[Scan])

object PlanView {
  /**
   * The physical plan Spark chose, before adaptive execution changes it at run time: its text with
   * the shuffles Spark added, and its file scans.
   */
  def of(df: DataFrame): PlanView = {
    val executed = df.queryExecution.executedPlan
    val plan = executed match {
      case adaptive: AdaptiveSparkPlanExec => adaptive.inputPlan
      case other => other
    }
    val scans = plan.collect { case s: FileSourceScanExec =>
      Scan(
        table = s.tableIdentifier.map(_.unquotedString).getOrElse(s.relation.location.rootPaths.mkString(",")),
        partitioned = s.relation.partitionSchema.nonEmpty,
        partitionFilters = s.partitionFilters.size,
        dataFilters = s.dataFilters.size)
    }
    PlanView(executed.treeString, scans)
  }
}

/** A check on a query plan. */
trait PlanRule {
  def name: String
  def check(plan: PlanView): Seq[Finding]
}

/** The rules [[PlanGuard]] applies by default: the plan shapes behind most slow Spark jobs. */
object PlanRules {

  /** A join without condition: every row of one side paired with every row of the other. */
  object CartesianProduct extends PlanRule {
    val name = "cartesian product"
    def check(plan: PlanView): Seq[Finding] =
      if (plan.text.contains("CartesianProduct"))
        Seq(Finding(name, Severity.Error, "a join without any condition multiplies the rows of both sides"))
      else Nil
  }

  /** A join without an equality condition: each row compared with every row of the broadcast side. */
  object NestedLoopJoin extends PlanRule {
    val name = "nested loop join"
    def check(plan: PlanView): Seq[Finding] =
      if (plan.text.contains("BroadcastNestedLoopJoin"))
        Seq(Finding(name, Severity.Warning,
          "a join without an equality condition compares every row with every broadcast row: " +
            "add an equality to the join, or a range key to join on"))
      else Nil
  }

  /** Python UDFs: every row is serialised to a Python worker and back. */
  object PythonUdf extends PlanRule {
    val name = "python udf"
    private val operators = Seq("BatchEvalPython", "ArrowEvalPython", "FlatMapGroupsInPandas", "MapInPandas")
    def check(plan: PlanView): Seq[Finding] =
      operators.filter(plan.text.contains).map(op =>
        Finding(name, Severity.Warning, s"$op: rows leave the JVM for Python; a built-in function avoids it"))
  }

  /** A partitioned table read without a filter on its partition columns: every partition is read. */
  object FullPartitionScan extends PlanRule {
    val name = "full partition scan"
    def check(plan: PlanView): Seq[Finding] =
      plan.scans.filter(s => s.partitioned && s.partitionFilters == 0).map(s =>
        Finding(name, Severity.Warning, s"${s.table} is read without a filter on its partition columns"))
  }

  /** All rows sent to one task: a window without PARTITION BY, or a global aggregate on many rows. */
  object SinglePartition extends PlanRule {
    val name = "single partition"
    def check(plan: PlanView): Seq[Finding] =
      if (plan.text.contains("Exchange SinglePartition"))
        Seq(Finding(name, Severity.Warning,
          "all rows go through one task (often a window without PARTITION BY): it does not scale"))
      else Nil
  }

  /** Many shuffles: each one writes and reads all its rows over the network. */
  final case class ManyShuffles(max: Int = 6) extends PlanRule {
    val name = "many shuffles"
    def check(plan: PlanView): Seq[Finding] = {
      val shuffles = "Exchange (hashpartitioning|rangepartitioning|RoundRobinPartitioning|SinglePartition)".r
        .findAllMatchIn(plan.text).size
      if (shuffles > max)
        Seq(Finding(name, Severity.Warning, s"$shuffles shuffles (more than $max): cache or restructure the query"))
      else Nil
    }
  }

  val default: Seq[PlanRule] =
    Seq(CartesianProduct, NestedLoopJoin, PythonUdf, FullPartitionScan, SinglePartition, ManyShuffles())
}

/**
 * Checks the physical plan of a query before it runs, so that a costly plan fails a test or a
 * deployment instead of a nightly job.
 *
 * {{{
 * PlanGuard.assertClean(gold)                        // in a unit test: errors fail it
 * PlanGuard.assertClean(gold, Severity.Warning)      // stricter
 * PlanGuard.check(gold).foreach(println)             // or just report
 * }}}
 *
 * Reads the plan through the classic Dataset API (dedicated access mode, or local tests).
 */
object PlanGuard {

  def check(df: DataFrame, rules: Seq[PlanRule] = PlanRules.default): Seq[Finding] =
    check(PlanView.of(df), rules)

  def check(plan: PlanView, rules: Seq[PlanRule]): Seq[Finding] = rules.flatMap(_.check(plan))

  /** Throws a [[PlanViolation]] if a finding is at least `failAt`. */
  def assertClean(df: DataFrame, failAt: Severity = Severity.Error, rules: Seq[PlanRule] = PlanRules.default): Unit = {
    val blocking = check(df, rules).filter(_.severity.level >= failAt.level)
    if (blocking.nonEmpty) throw new PlanViolation(blocking)
  }
}
