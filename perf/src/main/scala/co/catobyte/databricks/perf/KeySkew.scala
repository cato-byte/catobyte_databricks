package co.catobyte.databricks.perf

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * How unevenly rows are spread over the values of a key.
 *
 * A join or an aggregation sends all the rows of a key to one task: if one key holds a large share
 * of the rows, that task runs long after the others are done ("the job is stuck at 199/200").
 *
 * @param maxShare      share of all rows held by the biggest key
 * @param ratioToMedian rows of the biggest key divided by the rows of the median key
 */
final case class SkewReport(
    keys: Seq[String],
    rows: Long,
    distinctKeys: Long,
    topKeys: Seq[(String, Long)],
    maxShare: Double,
    ratioToMedian: Double) {

  /** Skewed: the biggest key is both far above the median and a real share of the data. */
  def isSkewed(minRatio: Double = 10.0, minShare: Double = 0.05): Boolean =
    ratioToMedian >= minRatio && maxShare >= minShare

  def advice: String =
    if (!isSkewed()) "no significant skew"
    else s"key ${topKeys.head._1} holds ${f"${maxShare * 100}%.1f"}% of the rows " +
      s"(${f"$ratioToMedian%.0f"} times the median key): keep adaptive skew join on, " +
      "filter or handle that key separately, or salt it"
}

object KeySkew {

  /** Measures skew in two aggregations; the top keys are given as `value1/value2`. */
  def of(df: DataFrame, keys: Seq[String], top: Int = 5): SkewReport = {
    require(keys.nonEmpty, "give at least one key column")
    val perKey = df.groupBy(keys.map(col): _*).count()
    val stats = perKey.agg(
      sum("count").as("rows"),
      count(lit(1)).as("keys"),
      max("count").as("max"),
      percentile_approx(col("count"), lit(0.5), lit(10000)).as("median")).head()

    val rows = Option(stats.get(0)).fold(0L)(_.asInstanceOf[Long])
    val biggest = Option(stats.get(2)).fold(0L)(_.asInstanceOf[Long])
    val median = Option(stats.get(3)).fold(0L)(_.asInstanceOf[Long])
    val topKeys = perKey.orderBy(col("count").desc).limit(top).collect().toSeq
      .map(r => keys.indices.map(i => String.valueOf(r.get(i))).mkString("/") -> r.getLong(keys.size))

    SkewReport(
      keys = keys,
      rows = rows,
      distinctKeys = stats.getLong(1),
      topKeys = topKeys,
      maxShare = if (rows == 0) 0.0 else biggest.toDouble / rows,
      ratioToMedian = if (median == 0) 0.0 else biggest.toDouble / median)
  }
}
