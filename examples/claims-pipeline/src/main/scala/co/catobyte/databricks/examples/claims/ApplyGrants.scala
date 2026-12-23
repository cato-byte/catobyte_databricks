package co.catobyte.databricks.examples.claims

import java.nio.file.{Files, Path}

import co.catobyte.databricks.governance.{GrantsAsCode, UnityCatalogGrants}
import org.apache.spark.sql.SparkSession

/**
 * The Databricks JAR task that applies the grants declared in Git: `ApplyGrants <grants file> [--dry-run]`.
 * Prints the plan, then runs it unless `--dry-run`.
 */
object ApplyGrants {
  def main(args: Array[String]): Unit = {
    require(args.nonEmpty, "usage: ApplyGrants <grants file> [--dry-run]")
    val spark = SparkSession.builder().getOrCreate()
    val desired = GrantsAsCode.parse(Files.readString(Path.of(args(0))))
    val plan = GrantsAsCode.plan(desired, new UnityCatalogGrants(spark))
    println(plan.summary)
    if (!args.contains("--dry-run")) GrantsAsCode.apply(plan, spark)
  }
}
