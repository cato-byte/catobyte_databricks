package co.catobyte.databricks.delta

import scala.concurrent.duration._

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/** What a merge did. `attempts` is more than 1 when concurrent writers forced retries. */
final case class MergeResult(
    sourceRows: Long,
    duplicatesDropped: Long,
    inserted: Long,
    updated: Long,
    deleted: Long,
    attempts: Int)

/** The source holds several different rows for one key, and nothing says which one wins. */
final class AmbiguousSourceException(message: String) extends RuntimeException(message)

/**
 * An upsert into a Delta table that avoids the common MERGE failures and waste.
 *
 *  - '''Duplicate keys in the source''' make MERGE fail ("multiple source rows matched"). With
 *    `orderBy`, the latest row per key wins; without it, exact duplicates are dropped and different
 *    rows for one key raise an [[AmbiguousSourceException]] that names some of the keys.
 *  - '''Null keys''' never match and would insert a new row at every run: they are rejected.
 *  - '''Rewriting unchanged rows''': with `updateOnlyIfChanged`, a matched row is updated only if a
 *    column differs (null-safe), so files holding unchanged rows are not rewritten.
 *  - '''Full scans of the target''': `targetFilter` (on alias `t`) lets Delta prune files, for
 *    example to the partitions or dates the batch can touch.
 *  - '''Out-of-order events''': with `ignoreOlder`, a matched row is updated or deleted only if
 *    the source row is newer by `orderBy` (a column of both tables), so a late event never
 *    overwrites a more recent state.
 *  - '''Concurrent writers''': conflicts are retried, see [[Retry]].
 *  - '''Deletes''': rows meeting `deleteWhen` (on alias `s`) delete the matching target row and are
 *    never inserted, as in a change feed.
 *
 * Columns are matched by name: the source may have more columns (an operation code, for example),
 * only those of the target are written.
 */
final case class SafeMerge(
    target: String,
    keys: Seq[String],
    orderBy: Option[String] = None,
    updateOnlyIfChanged: Boolean = true,
    deleteWhen: Option[String] = None,
    targetFilter: Option[String] = None,
    ignoreOlder: Boolean = false,
    maxAttempts: Int = 5,
    backoff: FiniteDuration = 1.second) {

  require(keys.nonEmpty, "a merge needs at least one key column")
  require(!ignoreOlder || orderBy.exists(_.matches("[A-Za-z0-9_]+")),
    "ignoreOlder needs orderBy to be a column of the source and the target")

  def run(source: DataFrame): MergeResult = {
    val spark = source.sparkSession
    val table = DeltaTable.forName(spark, target)
    val targetColumns = table.toDF.columns.toSeq
    val missingKeys = keys.filterNot(k => source.columns.contains(k) && targetColumns.contains(k))
    require(missingKeys.isEmpty, s"key columns missing from the source or the target: ${missingKeys.mkString(", ")}")

    val nullKeys = source.filter(keys.map(k => col(k).isNull).reduce(_ || _)).count()
    require(nullKeys == 0, s"$nullKeys source rows have a null key: they would never match")

    // The source is read once and kept, so that a retry merges exactly the same rows.
    val deduplicated = deduplicate(source).persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val sourceRows = source.count()
      val kept = deduplicated.count()
      val columns = targetColumns.filter(source.columns.contains)
      val (metrics, attempts) = Retry.onConflict(maxAttempts, backoff) {
        merge(table, deduplicated, columns).execute().collect().headOption
      }
      MergeResult(
        sourceRows = sourceRows,
        duplicatesDropped = sourceRows - kept,
        inserted = metric(metrics, "num_inserted_rows"),
        updated = metric(metrics, "num_updated_rows"),
        deleted = metric(metrics, "num_deleted_rows"),
        attempts = attempts)
    } finally deduplicated.unpersist()
  }

  /** One row per key: the latest by `orderBy`, or the only distinct one. */
  private[delta] def deduplicate(source: DataFrame): DataFrame = orderBy match {
    case Some(order) =>
      val latestFirst = Window.partitionBy(keys.map(col): _*).orderBy(expr(order).desc_nulls_last)
      source.withColumn("_catobyte_rank", row_number().over(latestFirst))
        .filter(col("_catobyte_rank") === 1)
        .drop("_catobyte_rank")
    case None =>
      val distinctRows = source.distinct()
      val ambiguous = distinctRows.groupBy(keys.map(col): _*).count().filter(col("count") > 1)
      val examples = ambiguous.limit(5).collect().map(r => keys.indices.map(r.get).mkString("/"))
      if (examples.nonEmpty)
        throw new AmbiguousSourceException(
          s"different source rows share a key (${examples.mkString(", ")}): set orderBy to keep the latest")
      distinctRows
  }

  private def merge(table: DeltaTable, source: DataFrame, columns: Seq[String]) = {
    val onKeys = keys.map(k => s"t.`$k` = s.`$k`").mkString(" AND ")
    val condition = targetFilter.fold(onKeys)(filter => s"($onKeys) AND ($filter)")
    val assignments = columns.map(c => s"`$c`" -> s"s.`$c`").toMap
    val changed = columns.filterNot(keys.contains).map(c => s"NOT (t.`$c` <=> s.`$c`)") match {
      case Seq() => "false"
      case conditions => conditions.mkString(" OR ")
    }

    val newer = orderBy.filter(_ => ignoreOlder).map(o => s"(t.`$o` IS NULL OR s.`$o` > t.`$o`)")
    def and(condition: String): String = newer.fold(condition)(n => s"($condition) AND $n")

    var builder = table.as("t").merge(source.as("s"), condition)
    deleteWhen.foreach(when => builder = builder.whenMatched(and(when)).delete())
    builder =
      if (updateOnlyIfChanged) builder.whenMatched(and(changed)).updateExpr(assignments)
      else builder.whenMatched(and("true")).updateExpr(assignments)
    deleteWhen match {
      case Some(when) => builder.whenNotMatched(s"NOT ($when)").insertExpr(assignments)
      case None => builder.whenNotMatched().insertExpr(assignments)
    }
  }

  private def metric(row: Option[Row], name: String): Long =
    row.filter(_.schema.fieldNames.contains(name)).map(r => r.getAs[Long](name)).getOrElse(0L)
}
