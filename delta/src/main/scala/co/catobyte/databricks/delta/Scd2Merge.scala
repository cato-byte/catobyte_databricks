package co.catobyte.databricks.delta

import scala.concurrent.duration._

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{BooleanType, StructField, StructType, TimestampType}
import org.apache.spark.storage.StorageLevel

/** What an SCD type 2 load did, per kind of source row. */
final case class Scd2Result(
    newKeys: Long,
    newVersions: Long,
    type1Updates: Long,
    lateChanges: Long,
    unchanged: Long,
    attempts: Int)

/**
 * Loads a slowly changing dimension (type 2) into a Delta table, in one MERGE.
 *
 * The target holds the source columns plus `valid_from`, `valid_to` (null for the current version)
 * and `is_current`. For each key of the source (the latest row by `effectiveFrom` if there are
 * several):
 *
 *  - a new key gets its first version, valid from its effective time;
 *  - a change to a `tracked` column closes the current version at the effective time and opens a
 *    new one; both happen in the same MERGE, so readers never see a key without a current version;
 *  - a change to another column only (type 1) is written into the current version;
 *  - a change dated at or before the start of the current version cannot be placed in history:
 *    it is not applied, and counted in `lateChanges`;
 *  - a row identical to the current version changes nothing, so loading twice is harmless.
 *
 * The MERGE needs each target row to match at most one source row, so a changed key appears twice
 * in the merged data: once with its key, to close the old version, and once with a null key,
 * which never matches and inserts the new version.
 */
final case class Scd2Merge(
    target: String,
    keys: Seq[String],
    tracked: Seq[String],
    effectiveFrom: String,
    maxAttempts: Int = 5,
    backoff: FiniteDuration = 1.second) {

  require(keys.nonEmpty, "an SCD type 2 load needs at least one key column")
  require(tracked.nonEmpty, "an SCD type 2 load needs at least one tracked column")

  import Scd2Merge._

  def run(source: DataFrame): Scd2Result = {
    val spark = source.sparkSession
    createTargetIfMissing(spark, source.schema)
    val latest = latestPerKey(source).persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val (result, attempts) = Retry.onConflict(maxAttempts, backoff)(load(spark, latest))
      result.copy(attempts = attempts)
    } finally latest.unpersist()
  }

  /** Creates the dimension table from the source schema, plus the validity columns. */
  def createTargetIfMissing(spark: SparkSession, sourceSchema: StructType): Unit =
    if (!spark.catalog.tableExists(target)) {
      val schema = StructType(sourceSchema.fields ++ Seq(
        StructField(ValidFrom, TimestampType),
        StructField(ValidTo, TimestampType),
        StructField(IsCurrent, BooleanType)))
      spark.createDataFrame(spark.sparkContext.emptyRDD[org.apache.spark.sql.Row], schema)
        .write.format("delta").saveAsTable(target)
    }

  private def load(spark: SparkSession, source: DataFrame): Scd2Result = {
    val table = DeltaTable.forName(spark, target)
    val targetColumns = table.toDF.columns.toSeq
    val dataColumns = targetColumns.filter(c => source.columns.contains(c))
    val type1 = dataColumns.filterNot(c => keys.contains(c) || tracked.contains(c) || c == effectiveFrom)

    val current = table.toDF.filter(col(IsCurrent)).select(
      (keys ++ tracked ++ type1).distinct.map(c => col(c).as(s"cur_$c")) :+ col(ValidFrom).as("cur_valid_from"): _*)
    val joined = source.join(current, keys.map(k => col(k) <=> col(s"cur_$k")).reduce(_ && _), "left")
    val classified = joined.withColumn(Action, classify(type1)).persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val counts = classified.groupBy(Action).count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap

      val withKey = classified.filter(col(Action).isin(NewKey, Close, Type1))
        .select(dataColumns.map(col) ++ keys.map(k => col(k).as(s"mk_$k")) :+ col(Action): _*)
      val newVersions = classified.filter(col(Action) === Close)
        .select(dataColumns.map(col) ++ keys.map(k => lit(null).cast(source.schema(k).dataType).as(s"mk_$k")) :+
          lit(NewKey).as(Action): _*)
      val staged = withKey.unionByName(newVersions)

      val onKey = keys.map(k => s"t.`$k` = s.`mk_$k`").mkString(" AND ") + s" AND t.$IsCurrent"
      val insert = dataColumns.map(c => s"`$c`" -> s"s.`$c`").toMap ++ Map(
        ValidFrom -> s"CAST(s.`$effectiveFrom` AS TIMESTAMP)", ValidTo -> "CAST(NULL AS TIMESTAMP)", IsCurrent -> "true")
      var merge = table.as("t").merge(staged.as("s"), onKey)
        .whenMatched(s"s.$Action = '$Close'")
        .updateExpr(Map(IsCurrent -> "false", ValidTo -> s"CAST(s.`$effectiveFrom` AS TIMESTAMP)"))
      if (type1.nonEmpty)
        merge = merge.whenMatched(s"s.$Action = '$Type1'").updateExpr(type1.map(c => s"`$c`" -> s"s.`$c`").toMap)
      merge.whenNotMatched().insertExpr(insert).execute()

      Scd2Result(
        newKeys = counts.getOrElse(NewKey, 0L),
        newVersions = counts.getOrElse(Close, 0L),
        type1Updates = counts.getOrElse(Type1, 0L),
        lateChanges = counts.getOrElse(Late, 0L),
        unchanged = counts.getOrElse(Unchanged, 0L),
        attempts = 1)
    } finally classified.unpersist()
  }

  private def classify(type1: Seq[String]): Column = {
    def differs(columns: Seq[String]): Column =
      columns.map(c => !(col(c) <=> col(s"cur_$c"))).foldLeft(lit(false))(_ || _)
    val trackedChanged = differs(tracked)
    when(keys.map(k => col(s"cur_$k").isNull).reduce(_ && _), NewKey)
      .when(trackedChanged && col(effectiveFrom) > col("cur_valid_from"), Close)
      .when(trackedChanged, Late)
      .when(differs(type1), Type1)
      .otherwise(Unchanged)
  }

  private def latestPerKey(source: DataFrame): DataFrame = {
    val latestFirst = Window.partitionBy(keys.map(col): _*).orderBy(col(effectiveFrom).desc)
    source.withColumn("_catobyte_rank", row_number().over(latestFirst))
      .filter(col("_catobyte_rank") === 1).drop("_catobyte_rank")
  }
}

object Scd2Merge {
  val ValidFrom = "valid_from"
  val ValidTo = "valid_to"
  val IsCurrent = "is_current"

  private val Action = "_catobyte_action"
  private val NewKey = "new_key"
  private val Close = "close"
  private val Type1 = "type1"
  private val Late = "late"
  private val Unchanged = "unchanged"
}
