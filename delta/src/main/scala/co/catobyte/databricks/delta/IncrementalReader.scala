package co.catobyte.databricks.delta

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/**
 * The changes of a table since the last batch a consumer processed.
 *
 * `fromVersion` to `toVersion` are table versions, both included. A first batch (`fromVersion`
 * -1) is the whole table at `toVersion`, as inserts.
 */
final case class ChangeBatch(changes: DataFrame, fromVersion: Long, toVersion: Long) {
  def isFirst: Boolean = fromVersion < 0
}

/** Another run committed a batch first, or the checkpoint was changed by hand. */
final class CheckpointConflictException(message: String) extends RuntimeException(message)

/**
 * Reads a Delta table incrementally with Change Data Feed, keeping its position in a checkpoint table.
 *
 * A job reads a batch, writes its result, then commits the batch: if the job fails in between, the
 * next run reads the same changes again, so the write must be idempotent ([[SafeMerge]] is). The
 * last version is pinned when the batch is read, so changes committed meanwhile go into the next
 * batch rather than being half-read.
 *
 * {{{
 * val reader = IncrementalReader("main.bronze.claims", consumer = "silver_claims")
 * reader.read().foreach { batch =>
 *   SafeMerge("main.silver.claims", keys = Seq("claim_id"), deleteWhen = Some("s._change_type = 'delete'"))
 *     .run(IncrementalReader.latestPerKey(batch.changes, Seq("claim_id")))
 *   reader.commit(batch)
 * }
 * }}}
 */
final case class IncrementalReader(
    source: String,
    consumer: String,
    checkpointTable: String = IncrementalReader.DefaultCheckpointTable) {

  import IncrementalReader._

  /** The changes since the last committed batch, or None if the table has not changed. */
  def read(): Option[ChangeBatch] = {
    val spark = SparkSession.active
    ensureCheckpointTable(spark)
    val latest = DeltaTable.forName(spark, source).history(1).select("version").head().getLong(0)
    lastCommitted() match {
      case None =>
        val snapshot = spark.read.format("delta").option("versionAsOf", latest).table(source)
          .withColumn(ChangeType, lit("insert"))
          .withColumn(CommitVersion, lit(latest))
          .withColumn(CommitTimestamp, current_timestamp())
        Some(ChangeBatch(snapshot, -1L, latest))
      case Some(last) if last >= latest => None
      case Some(last) =>
        requireChangeDataFeed(spark)
        val changes = spark.read.format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", last + 1)
          .option("endingVersion", latest)
          .table(source)
        Some(ChangeBatch(changes, last + 1, latest))
    }
  }

  /**
   * Records the batch as processed. Fails if the checkpoint moved since the batch was read, so two
   * runs of the same consumer cannot both process a batch without one of them noticing.
   */
  def commit(batch: ChangeBatch): Unit = {
    val spark = SparkSession.active
    val expected = if (batch.isFirst) None else Some(batch.fromVersion - 1)
    val found = lastCommitted()
    if (found != expected)
      throw new CheckpointConflictException(
        s"checkpoint of $consumer on $source is at ${found.getOrElse("nothing")}, " +
          s"expected ${expected.getOrElse("nothing")}: another run committed first")
    val row = spark.sql(
      s"SELECT '${sqlString(source)}' AS source, '${sqlString(consumer)}' AS consumer, " +
        s"CAST(${batch.toVersion} AS BIGINT) AS last_version, current_timestamp() AS committed_at")
    val result = DeltaTable.forName(spark, checkpointTable).as("t")
      .merge(row.as("s"), "t.source = s.source AND t.consumer = s.consumer")
      .whenMatched(expected.fold("false")(v => s"t.last_version = $v")).updateAll()
      .whenNotMatched(if (expected.isEmpty) "true" else "false").insertAll()
      .execute().head()
    if (result.getAs[Long]("num_affected_rows") != 1L)
      throw new CheckpointConflictException(s"checkpoint of $consumer on $source moved while committing")
  }

  /** The last version processed, if any. */
  def lastCommitted(): Option[Long] = {
    val spark = SparkSession.active
    ensureCheckpointTable(spark)
    spark.table(checkpointTable)
      .filter(col("source") === source && col("consumer") === consumer)
      .select("last_version").collect().headOption.map(_.getLong(0))
  }

  private def ensureCheckpointTable(spark: SparkSession): Unit =
    spark.sql(s"CREATE TABLE IF NOT EXISTS $checkpointTable " +
      "(source STRING, consumer STRING, last_version BIGINT, committed_at TIMESTAMP) USING delta")

  private def requireChangeDataFeed(spark: SparkSession): Unit = {
    val properties = spark.sql(s"DESCRIBE DETAIL $source").select("properties").head().getMap[String, String](0)
    if (!properties.get("delta.enableChangeDataFeed").exists(_.equalsIgnoreCase("true")))
      throw new IllegalStateException(
        s"Change Data Feed is off on $source: " +
          s"ALTER TABLE $source SET TBLPROPERTIES (delta.enableChangeDataFeed = true), then read again")
  }
}

object IncrementalReader {
  val DefaultCheckpointTable = "catobyte_cdf_checkpoints"

  val ChangeType = "_change_type"
  val CommitVersion = "_commit_version"
  val CommitTimestamp = "_commit_timestamp"

  /**
   * The last change of each key in a batch, ready for a MERGE: update pre-images are dropped, and a
   * key changed several times keeps only its latest change (a delete stays a delete).
   */
  def latestPerKey(changes: DataFrame, keys: Seq[String]): DataFrame = {
    val latestFirst = Window.partitionBy(keys.map(col): _*)
      .orderBy(col(CommitVersion).desc, when(col(ChangeType) === "delete", 0).otherwise(1))
    changes.filter(col(ChangeType) =!= "update_preimage")
      .withColumn("_catobyte_rank", row_number().over(latestFirst))
      .filter(col("_catobyte_rank") === 1)
      .drop("_catobyte_rank")
  }

  private def sqlString(value: String): String = value.replace("'", "''")
}
