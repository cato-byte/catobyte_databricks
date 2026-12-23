package co.catobyte.databricks.quality

import org.apache.spark.sql.functions._

/**
 * Keeps quarantined rows in one Delta table for all contracts, so that they can be inspected,
 * fixed and replayed:
 *
 * {{{
 * contract STRING, run_id STRING, quarantined_at TIMESTAMP, violations ARRAY<STRING>, row STRING (JSON)
 * }}}
 *
 * The row is stored as JSON, so rows of any schema fit in the same table.
 */
object Quarantine {

  /** Appends the quarantined rows of a check; returns how many were written. */
  def write(checked: Checked, table: String, runId: String): Long = {
    val count = checked.report.quarantinedRows
    if (count > 0) {
      val data = checked.quarantined.columns.filterNot(_ == Contract.ViolationsColumn).map(c => col(s"`$c`"))
      checked.quarantined
        .select(
          lit(checked.report.contract).as("contract"),
          lit(runId).as("run_id"),
          current_timestamp().as("quarantined_at"),
          col(Contract.ViolationsColumn).as("violations"),
          to_json(struct(data.toIndexedSeq: _*)).as("row"))
        .write.format("delta").mode("append").saveAsTable(table)
    }
    count
  }
}
