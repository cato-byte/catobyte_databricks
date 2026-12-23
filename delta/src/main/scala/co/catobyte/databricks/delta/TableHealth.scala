package co.catobyte.databricks.delta

import java.sql.Timestamp
import java.time.{Duration, Instant}

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._

/**
 * One maintenance action for a table. `automatic` actions are safe to run unattended
 * ([[TableHealth.maintain]] runs them); the others change the table layout and are for a person
 * to decide.
 */
final case class Advice(kind: String, reason: String, sql: String, automatic: Boolean)

/** Thresholds of the advice, with defaults suited to most tables. */
final case class HealthThresholds(
    smallFileBytes: Long = 32L * 1024 * 1024,
    minFilesToCompact: Int = 50,
    vacuumEvery: Duration = Duration.ofDays(7),
    smallPartitionBytes: Long = 1024L * 1024 * 1024)

/**
 * What a Delta table looks like on storage, read from DESCRIBE DETAIL and the table history.
 *
 * The usual causes of slow Delta tables: many small files (frequent small writes, streaming,
 * MERGE), files removed but never vacuumed (storage cost, slow listing), partitions too small to
 * be worth it (a partition per day of a small table), and rewrites of whole files to delete a few
 * rows (no deletion vectors).
 */
final case class TableHealth(
    table: String,
    numFiles: Long,
    sizeInBytes: Long,
    partitionColumns: Seq[String],
    clusteringColumns: Seq[String],
    partitions: Option[Long],
    deletionVectors: Boolean,
    lastOptimize: Option[Instant],
    lastVacuum: Option[Instant],
    filesRemovedSinceVacuum: Long) {

  def averageFileBytes: Long = if (numFiles == 0) 0 else sizeInBytes / numFiles

  /** The maintenance this table needs, most useful first. */
  def advise(thresholds: HealthThresholds = HealthThresholds(), now: Instant = Instant.now()): Seq[Advice] = {
    val compact =
      if (numFiles >= thresholds.minFilesToCompact && averageFileBytes < thresholds.smallFileBytes)
        Some(Advice("OPTIMIZE",
          s"$numFiles files of ${mb(averageFileBytes)} on average: compacting them speeds up every read",
          s"OPTIMIZE $table", automatic = true))
      else None

    val vacuumDue = lastVacuum.forall(at => Duration.between(at, now).compareTo(thresholds.vacuumEvery) > 0)
    val vacuum =
      if (filesRemovedSinceVacuum > 0 && vacuumDue)
        Some(Advice("VACUUM",
          s"$filesRemovedSinceVacuum files were removed from the table since the last VACUUM " +
            s"(${lastVacuum.fold("never")(_.toString)}) and are still on storage",
          s"VACUUM $table", automatic = true))
      else None

    val deletion =
      if (!deletionVectors)
        Some(Advice("DELETION VECTORS",
          "without deletion vectors, a MERGE, UPDATE or DELETE rewrites whole files to change a few rows",
          s"ALTER TABLE $table SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)", automatic = false))
      else None

    val clustering = partitions.collect {
      case count if count > 0 && sizeInBytes / count < thresholds.smallPartitionBytes =>
        Advice("LIQUID CLUSTERING",
          s"$count partitions of ${mb(sizeInBytes / count)} on average: too small to be worth partitioning. " +
            "Liquid clustering keeps data skipping without the small files",
          s"CREATE OR REPLACE TABLE $table CLUSTER BY (${partitionColumns.mkString(", ")}) AS SELECT * FROM $table",
          automatic = false)
    }

    Seq(compact, vacuum, deletion, clustering).flatten
  }

  private def mb(bytes: Long): String = f"${bytes / 1024.0 / 1024.0}%.1f MB"
}

object TableHealth {

  /** Reads the health of a Delta table. Counting partitions reads the partition columns. */
  def of(spark: SparkSession, table: String): TableHealth = {
    val detail = spark.sql(s"DESCRIBE DETAIL $table").head()
    val properties = detail.getAs[scala.collection.Map[String, String]]("properties")
    val partitionColumns = detail.getAs[scala.collection.Seq[String]]("partitionColumns").toSeq
    val clusteringColumns =
      if (detail.schema.fieldNames.contains("clusteringColumns"))
        Option(detail.getAs[scala.collection.Seq[String]]("clusteringColumns")).map(_.toSeq).getOrElse(Seq.empty)
      else Seq.empty

    val history = DeltaTable.forName(spark, table).history()
      .select("version", "timestamp", "operation", "operationMetrics")
      .orderBy(col("version").desc)
      .collect().toSeq
    val lastOptimize = history.find(_.getAs[String]("operation") == "OPTIMIZE").map(timestamp)
    val lastVacuumRow = history.find(_.getAs[String]("operation") == "VACUUM END")
    val sinceVacuum = lastVacuumRow.fold(history)(v => history.filter(_.getAs[Long]("version") > v.getAs[Long]("version")))

    TableHealth(
      table = table,
      numFiles = detail.getAs[Long]("numFiles"),
      sizeInBytes = detail.getAs[Long]("sizeInBytes"),
      partitionColumns = partitionColumns,
      clusteringColumns = clusteringColumns,
      partitions =
        if (partitionColumns.isEmpty) None
        else Some(spark.table(table).select(partitionColumns.map(col): _*).distinct().count()),
      deletionVectors = properties.get("delta.enableDeletionVectors").exists(_.equalsIgnoreCase("true")),
      lastOptimize = lastOptimize,
      lastVacuum = lastVacuumRow.map(timestamp),
      filesRemovedSinceVacuum = sinceVacuum.map(removedFiles).sum)
  }

  /** Runs the automatic advice (OPTIMIZE, VACUUM) and returns what was run. */
  def maintain(spark: SparkSession, table: String, thresholds: HealthThresholds = HealthThresholds()): Seq[Advice] = {
    val toRun = of(spark, table).advise(thresholds).filter(_.automatic)
    toRun.foreach(advice => spark.sql(advice.sql))
    toRun
  }

  private def timestamp(row: Row): Instant = row.getAs[Timestamp]("timestamp").toInstant

  private def removedFiles(row: Row): Long = {
    val metrics = Option(row.getAs[scala.collection.Map[String, String]]("operationMetrics")).getOrElse(Map.empty)
    metrics.get("numRemovedFiles").orElse(metrics.get("numFilesRemoved")).flatMap(_.toLongOption).getOrElse(0L)
  }
}
