package co.catobyte.databricks.governance

import scala.util.matching.Regex

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.StringType

/**
 * Recognises one kind of personal data in a value. `valid` checks what a pattern cannot, such as
 * a check digit, which removes most false positives.
 *
 * @param mask SQL expression on `value` that hides the data, used in column masks
 */
final case class Detector(name: String, pattern: Regex, mask: String, valid: String => Boolean = _ => true) {
  def matches(value: String): Boolean = {
    val v = value.trim
    pattern.matches(v) && valid(v)
  }
}

object Detectors {

  private def digits(value: String): Seq[Int] = value.filter(_.isDigit).map(_.asDigit)

  /** Luhn check digit, used by payment cards. */
  def luhn(value: String): Boolean = {
    val sum = digits(value).reverse.zipWithIndex.map { case (d, i) =>
      if (i % 2 == 1) { val x = d * 2; if (x > 9) x - 9 else x } else d
    }.sum
    sum % 10 == 0
  }

  /** IBAN check: the number, rearranged, modulo 97 is 1. */
  def ibanChecksum(value: String): Boolean = {
    val compact = value.replace(" ", "").toUpperCase
    val rearranged = compact.drop(4) + compact.take(4)
    BigInt(rearranged.map(c => if (c.isDigit) c.toString else (c - 'A' + 10).toString).mkString) % 97 == 1
  }

  /** EAN-13 check digit, used by Swiss social security numbers (AHV/AVS). */
  def ean13(value: String): Boolean = {
    val d = digits(value)
    d.size == 13 && (10 - d.take(12).zipWithIndex.map { case (x, i) => if (i % 2 == 1) x * 3 else x }.sum % 10) % 10 == d(12)
  }

  val Email: Detector = Detector("email", "[\\w.+-]+@[\\w-]+(\\.[\\w-]+)+".r,
    mask = "regexp_replace(value, '^[^@]+', '***')")

  val SwissSocialSecurity: Detector = Detector("swiss_ahv", "756\\.?\\d{4}\\.?\\d{4}\\.?\\d{2}".r,
    mask = "'756.****.****.**'", valid = ean13)

  val Iban: Detector = Detector("iban", "[A-Z]{2}\\d{2}( ?[A-Z0-9]){11,30}".r,
    mask = "concat(left(value, 4), ' **** ', right(value, 4))", valid = ibanChecksum)

  val PaymentCard: Detector = Detector("payment_card", "\\d([ -]?\\d){12,18}".r,
    mask = "concat('**** ', right(regexp_replace(value, '[^0-9]', ''), 4))", valid = luhn)

  val Phone: Detector = Detector("phone", "(\\+|00|0)[1-9][0-9 ./()-]{7,16}[0-9]".r,
    mask = "concat('*** ', right(value, 2))", valid = v => (9 to 15).contains(digits(v).size))

  /** Most specific first: a value is attributed to the first detector it matches. */
  val all: Seq[Detector] = Seq(Email, SwissSocialSecurity, Iban, PaymentCard, Phone)
}

/** A column that holds personal data: `matches` of the `sampled` non-null values were recognised. */
final case class PiiFinding(column: String, detector: String, matches: Long, sampled: Long) {
  def share: Double = if (sampled == 0) 0.0 else matches.toDouble / sampled
}

/**
 * Finds the columns that hold personal data, from a sample of their values, and writes the SQL to
 * tag and mask them in Unity Catalog.
 *
 * {{{
 * val findings = PiiScanner.scan(spark.table("main.bronze.policyholders"))
 * PiiScanner.tagStatements("main.bronze.policyholders", findings).foreach(spark.sql)
 * PiiScanner.maskStatements("main.bronze.policyholders", findings, "main.governance", "pii-readers")
 * }}}
 *
 * Only string columns are scanned, on `sampleRows` rows read to the driver: a cheap check meant to
 * run on every new table, not a guarantee. A column is reported when at least `minShare` of its
 * sampled non-null values are recognised by one detector.
 */
object PiiScanner {

  def scan(
      df: DataFrame,
      sampleRows: Int = 1000,
      minShare: Double = 0.3,
      detectors: Seq[Detector] = Detectors.all): Seq[PiiFinding] = {
    val columns = df.schema.fields.filter(_.dataType == StringType).map(_.name).toSeq
    if (columns.isEmpty) return Nil
    val sample = df.select(columns.map(c => df.col(s"`$c`")): _*).limit(sampleRows).collect()

    columns.zipWithIndex.flatMap { case (column, i) =>
      val values = sample.flatMap(r => Option(r.getString(i))).filter(_.trim.nonEmpty)
      val counts = values.flatMap(v => detectors.find(_.matches(v)).map(_.name)).groupBy(identity).view.mapValues(_.length)
      counts.maxByOption(_._2).map { case (detector, n) => PiiFinding(column, detector, n, values.length) }
        .filter(_.share >= minShare)
    }
  }

  /** Tags each column with `pii = <kind>`, so that policies and searches can find it. */
  def tagStatements(table: String, findings: Seq[PiiFinding]): Seq[String] =
    findings.map(f => s"ALTER TABLE $table ALTER COLUMN `${f.column}` SET TAGS ('pii' = '${f.detector}')")

  /**
   * One masking function per kind of data, in `functionSchema`, and one mask per column: members
   * of `readerGroup` see the values, everyone else sees them masked.
   */
  def maskStatements(
      table: String,
      findings: Seq[PiiFinding],
      functionSchema: String,
      readerGroup: String,
      detectors: Seq[Detector] = Detectors.all): Seq[String] = {
    require(!readerGroup.contains("'"), s"not a group name: $readerGroup")
    val byName = detectors.map(d => d.name -> d).toMap
    val kinds = findings.map(_.detector).distinct
    val functions = kinds.map { kind =>
      s"CREATE OR REPLACE FUNCTION $functionSchema.mask_$kind(value STRING) RETURNS STRING " +
        s"RETURN CASE WHEN is_account_group_member('$readerGroup') THEN value ELSE ${byName(kind).mask} END"
    }
    val masks = findings.map(f => s"ALTER TABLE $table ALTER COLUMN `${f.column}` SET MASK $functionSchema.mask_${f.detector}")
    functions ++ masks
  }
}
