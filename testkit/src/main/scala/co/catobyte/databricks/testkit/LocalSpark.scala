package co.catobyte.databricks.testkit

import java.nio.file.Files

import org.apache.spark.sql.SparkSession

/** A Delta-enabled local Spark session, small enough for a laptop or a CI runner. One per JVM. */
object LocalSpark {

  lazy val session: SparkSession = {
    val warehouse = Files.createTempDirectory("catobyte-spark-warehouse").toFile
    warehouse.deleteOnExit()
    SparkSession
      .builder()
      .master("local[2]")
      .appName("catobyte-databricks-tests")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.default.parallelism", "2")
      .config("spark.databricks.delta.snapshotPartitions", "2")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .getOrCreate()
  }
}
