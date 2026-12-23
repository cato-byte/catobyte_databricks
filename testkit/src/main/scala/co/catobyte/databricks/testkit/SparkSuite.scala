package co.catobyte.databricks.testkit

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.funsuite.AnyFunSuite

/** Base class for tests that need Spark: a shared local session and a few helpers. */
abstract class SparkSuite extends AnyFunSuite {

  protected lazy val spark: SparkSession = LocalSpark.session

  /** A table name no other test uses, so tests stay independent: `claims_3`. */
  protected def uniqueTable(prefix: String): String = s"${prefix}_${SparkSuite.counter.incrementAndGet()}"

  /** Creates a Delta table from rows given as a SQL VALUES list: `"('a', 1), ('b', 2)"`. */
  protected def createTable(name: String, columns: String, values: String, properties: String = ""): Unit = {
    val props = if (properties.isEmpty) "" else s" TBLPROPERTIES ($properties)"
    spark.sql(s"CREATE TABLE $name ($columns) USING delta$props")
    if (values.nonEmpty) spark.sql(s"INSERT INTO $name VALUES $values")
  }

  /** A DataFrame from a SQL VALUES list, with named columns. */
  protected def rows(columns: String, values: String): DataFrame =
    spark.sql(s"SELECT * FROM VALUES $values AS t($columns)")

  /** The rows of a DataFrame as sorted lists of values, for order-independent comparisons. */
  protected def collect(df: DataFrame, columns: String*): Seq[Seq[Any]] = {
    val selected = if (columns.isEmpty) df else df.select(columns.head, columns.tail: _*)
    selected.collect().toSeq.map(_.toSeq).sortBy(_.mkString("|"))
  }

  protected def assertRows(df: DataFrame, columns: String*)(expected: Seq[Any]*): Unit =
    assert(collect(df, columns: _*) == expected.sortBy(_.mkString("|")))

  protected def single(df: DataFrame): Row = {
    val all = df.collect()
    assert(all.length == 1, s"expected one row, got ${all.length}")
    all.head
  }
}

private object SparkSuite {
  val counter = new AtomicInteger()
}
