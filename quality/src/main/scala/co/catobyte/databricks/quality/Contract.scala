package co.catobyte.databricks.quality

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DataType, StructType}

/** What happens to the rows that break a rule. */
sealed trait OnViolation
object OnViolation {
  /** The row is not loaded; it is kept aside with the names of the rules it broke. */
  case object Quarantine extends OnViolation
  /** The row is loaded and counted. */
  case object Warn extends OnViolation
  /** The whole batch is refused. */
  case object Fail extends OnViolation
}

/** A rule: a SQL condition every good row meets, such as `amount >= 0`. A null result breaks it. */
final case class Rule(name: String, condition: String, onViolation: OnViolation = OnViolation.Quarantine)

/** A column the data must have. A `required` column must not be null (rows without it are quarantined). */
final case class Field(name: String, dataType: DataType, required: Boolean = false)

/** What to do with columns the contract does not list. */
sealed trait ExtraColumns
object ExtraColumns {
  /** Keep them: a new column upstream does not stop the pipeline. */
  case object Keep extends ExtraColumns
  /** Remove them, so that the output has exactly the contract's columns. */
  case object Drop extends ExtraColumns
  /** Refuse the batch. */
  case object Reject extends ExtraColumns
}

/** The batch breaks the contract: its schema is wrong, or a FAIL rule is broken. */
final class ContractViolation(message: String) extends RuntimeException(message)

/** What a check found. `violations` counts the rows breaking each rule. */
final case class QualityReport(
    contract: String,
    rows: Long,
    validRows: Long,
    quarantinedRows: Long,
    violations: Map[String, Long],
    notes: Seq[String]) {
  def warnings(contract: Contract): Map[String, Long] =
    violations.filter { case (rule, _) => contract.allRules.exists(r => r.name == rule && r.onViolation == OnViolation.Warn) }
}

/** The result of a check: the rows to load, the rows to keep aside, and the counts. */
final case class Checked(valid: DataFrame, quarantined: DataFrame, report: QualityReport)

/**
 * A data contract: the schema a batch must have and the rules its rows must meet, checked before
 * the batch is written.
 *
 * The schema is checked first (missing columns and wrong types refuse the batch, since nothing
 * downstream would work). Then every rule is evaluated in a single pass over the data: each row
 * gets the list of the rules it breaks, and the counts per rule are computed in one aggregation.
 * `valid` and `quarantined` are lazy DataFrames on the same input.
 *
 * {{{
 * val claims = Contract("claims",
 *   fields = Seq(Field("claim_id", StringType, required = true), Field("amount", DoubleType)),
 *   rules = Seq(Rule("positive amount", "amount > 0"),
 *               Rule("known currency", "currency IN ('CHF', 'EUR')", OnViolation.Warn)))
 * val checked = claims.check(batch)
 * }}}
 */
final case class Contract(
    name: String,
    fields: Seq[Field],
    rules: Seq[Rule] = Nil,
    extraColumns: ExtraColumns = ExtraColumns.Keep) {

  /** The declared rules, plus one QUARANTINE rule per required column. */
  def allRules: Seq[Rule] =
    fields.filter(_.required).map(f => Rule(s"${f.name} is required", s"`${f.name}` IS NOT NULL")) ++ rules

  def check(df: DataFrame): Checked = {
    val (input, notes) = conform(df)
    val annotated = input.withColumn(Contract.ViolationsColumn, violations)

    val counts = annotated.agg(
      count(lit(1)).as("rows"),
      (sum(when(isQuarantined, 1).otherwise(0)).as("quarantined") +:
        allRules.map(r => sum(when(array_contains(col(Contract.ViolationsColumn), r.name), 1).otherwise(0)).as(r.name)): _*)
    ).head()
    val rows = counts.getLong(0)
    val quarantined = Option(counts.get(1)).fold(0L)(_.asInstanceOf[Long])
    val perRule = allRules.zipWithIndex.map { case (r, i) => r.name -> Option(counts.get(i + 2)).fold(0L)(_.asInstanceOf[Long]) }
      .filter(_._2 > 0).toMap

    val failed = allRules.filter(r => r.onViolation == OnViolation.Fail && perRule.contains(r.name))
    if (failed.nonEmpty)
      throw new ContractViolation(
        s"contract $name: ${failed.map(r => s"${perRule(r.name)} rows break '${r.name}'").mkString(", ")}")

    Checked(
      valid = annotated.filter(!isQuarantined).drop(Contract.ViolationsColumn),
      quarantined = annotated.filter(isQuarantined),
      report = QualityReport(name, rows, rows - quarantined, quarantined, perRule, notes))
  }

  /** Checks the schema; returns the input to evaluate and notes on what was tolerated. */
  private def conform(df: DataFrame): (DataFrame, Seq[String]) = {
    val actual = df.schema.map(f => f.name.toLowerCase -> f.dataType).toMap
    val missing = fields.filterNot(f => actual.contains(f.name.toLowerCase)).map(f => s"missing column ${f.name}")
    val wrongType = fields.flatMap { f =>
      actual.get(f.name.toLowerCase).filter(_ != f.dataType)
        .map(found => s"column ${f.name} is ${found.simpleString}, expected ${f.dataType.simpleString}")
    }
    val declared = fields.map(_.name.toLowerCase).toSet
    val extra = df.columns.filterNot(c => declared.contains(c.toLowerCase)).toSeq
    val rejected = if (extraColumns == ExtraColumns.Reject) extra.map(c => s"unexpected column $c") else Nil

    val problems = missing ++ wrongType ++ rejected
    if (problems.nonEmpty) throw new ContractViolation(s"contract $name: ${problems.mkString(", ")}")

    extraColumns match {
      case ExtraColumns.Drop if extra.nonEmpty =>
        (df.select(fields.map(f => col(s"`${f.name}`")): _*), Seq(s"dropped columns ${extra.mkString(", ")}"))
      case ExtraColumns.Keep if extra.nonEmpty =>
        (df, Seq(s"kept columns not in the contract: ${extra.mkString(", ")}"))
      case _ => (df, Nil)
    }
  }

  /** The names of the rules a row breaks; a condition that evaluates to null counts as broken. */
  private def violations = {
    val broken = allRules.map(r => when(!coalesce(expr(r.condition), lit(false)), lit(r.name)))
    if (broken.isEmpty) array().cast("array<string>")
    else filter(array(broken: _*), _.isNotNull)
  }

  private def isQuarantined = {
    val names = allRules.filter(_.onViolation == OnViolation.Quarantine).map(_.name)
    if (names.isEmpty) lit(false) else exists(col(Contract.ViolationsColumn), _.isin(names: _*))
  }
}

object Contract {
  /** The column that lists, for each quarantined row, the rules it broke. */
  val ViolationsColumn = "_violations"

  /** A contract matching an existing schema, such as the target table's. */
  def of(name: String, schema: StructType, rules: Seq[Rule] = Nil, required: Set[String] = Set.empty): Contract =
    Contract(name, schema.fields.toSeq.map(f => Field(f.name, f.dataType, required.contains(f.name))), rules)
}
