package co.catobyte.databricks.governance

import org.apache.spark.sql.{DataFrame, SparkSession}

/** A Unity Catalog object that privileges are granted on, such as `TABLE main.claims.silver`. */
final case class Securable(kind: String, name: String) {
  require(Securable.Kinds.contains(kind), s"unknown securable kind $kind: one of ${Securable.Kinds.mkString(", ")}")
  require(name.split('.').forall(_.matches("[A-Za-z0-9_-]+")), s"not a plain object name: $name")

  /** `TABLE `main`.`claims`.`silver``: each part quoted. */
  def sql: String = s"$kind ${name.split('.').map(p => s"`$p`").mkString(".")}"
}

object Securable {
  val Kinds: Set[String] = Set("CATALOG", "SCHEMA", "TABLE", "VOLUME", "FUNCTION")
}

/** One privilege of one principal (user, group or service principal) on one securable. */
final case class Grant(securable: Securable, privilege: String, principal: String) {
  require(!principal.contains("`") && principal.trim.nonEmpty, s"not a principal name: $principal")

  def grantSql: String = s"GRANT $privilege ON ${securable.sql} TO `$principal`"
  def revokeSql: String = s"REVOKE $privilege ON ${securable.sql} FROM `$principal`"
}

/** What to change so that the catalog matches the declared grants. */
final case class GrantPlan(toGrant: Seq[Grant], toRevoke: Seq[Grant]) {
  def isEmpty: Boolean = toGrant.isEmpty && toRevoke.isEmpty

  /** Grants first, then revokes, so that nobody loses an access that is only being moved. */
  def statements: Seq[String] = toGrant.map(_.grantSql) ++ toRevoke.map(_.revokeSql)

  def summary: String =
    if (isEmpty) "grants are up to date"
    else s"${toGrant.size} to grant, ${toRevoke.size} to revoke:\n" + statements.map("  " + _).mkString("\n")
}

/** Where the current grants are read from. */
trait GrantSource {
  def grantsOn(securable: Securable): Seq[Grant]
}

/** The current grants of a Unity Catalog metastore, read with SHOW GRANTS. */
final class UnityCatalogGrants(spark: SparkSession) extends GrantSource {
  def grantsOn(securable: Securable): Seq[Grant] =
    UnityCatalogGrants.fromShowGrants(securable, spark.sql(s"SHOW GRANTS ON ${securable.sql}"))
}

object UnityCatalogGrants {

  /**
   * The direct grants of a securable, from the output of SHOW GRANTS (columns Principal,
   * ActionType, ObjectType, ObjectKey). SHOW GRANTS also lists the grants inherited from the
   * parent schema and catalog: those are left out, since they are managed on the parent. Ownership
   * is not a grant and is left out too.
   */
  def fromShowGrants(securable: Securable, rows: DataFrame): Seq[Grant] =
    rows.collect().toSeq
      .filter(r => r.getAs[String]("ObjectType").equalsIgnoreCase(securable.kind))
      .filter(r => r.getAs[String]("ObjectKey").replace("`", "").equalsIgnoreCase(securable.name))
      .filterNot(r => r.getAs[String]("ActionType").equalsIgnoreCase("OWN"))
      .map(r => Grant(securable, r.getAs[String]("ActionType").toUpperCase, r.getAs[String]("Principal")))
}

/** The declared grants file has an error, reported with its line number. */
final class GrantsFileException(message: String) extends RuntimeException(message)

/**
 * Unity Catalog grants as code: the grants are declared in a text file kept in Git, reviewed like
 * code, and applied by the deployment pipeline.
 *
 * {{{
 * # securable                     privileges              principal
 * CATALOG main                    USE CATALOG          -> data-analysts
 * SCHEMA  main.claims             USE SCHEMA, SELECT   -> data-analysts
 * TABLE   main.claims.silver      SELECT, MODIFY       -> claims-engineers
 * }}}
 *
 * [[plan]] compares the file with the catalog. Only the securables named in the file are managed:
 * on those, grants missing from the catalog are added and grants not in the file are revoked;
 * other objects are left alone. Review `plan.summary` (a pull request comment, for instance) and
 * run [[apply]].
 */
object GrantsAsCode {

  val Privileges: Set[String] = Set(
    "ALL PRIVILEGES", "APPLY TAG", "BROWSE", "CREATE CATALOG", "CREATE FUNCTION", "CREATE MATERIALIZED VIEW",
    "CREATE MODEL", "CREATE SCHEMA", "CREATE TABLE", "CREATE VOLUME", "EXECUTE", "MANAGE", "MODIFY",
    "READ FILES", "READ VOLUME", "REFRESH", "SELECT", "USE CATALOG", "USE SCHEMA", "WRITE FILES", "WRITE VOLUME")

  def parse(text: String): Seq[Grant] =
    text.linesIterator.zipWithIndex.flatMap { case (raw, index) =>
      val line = raw.takeWhile(_ != '#').trim
      if (line.isEmpty) Nil
      else
        try parseLine(line)
        catch {
          case e: GrantsFileException => throw new GrantsFileException(s"line ${index + 1}: ${e.getMessage}")
          case e: IllegalArgumentException => throw new GrantsFileException(s"line ${index + 1}: ${e.getMessage}")
        }
    }.toSeq.distinct

  private def parseLine(line: String): Seq[Grant] = line.split("->", -1) match {
    case Array(left, principal) =>
      left.trim.split("\\s+", 3) match {
        case Array(kind, name, privileges) =>
          val securable = Securable(kind.toUpperCase, name)
          privileges.split(",").toSeq.map(_.trim.replaceAll("\\s+", " ").toUpperCase).map { privilege =>
            if (!Privileges.contains(privilege)) throw new GrantsFileException(s"unknown privilege $privilege")
            Grant(securable, privilege, principal.trim)
          }
        case _ => throw new GrantsFileException("expected: KIND name PRIVILEGE[, PRIVILEGE] -> principal")
      }
    case _ => throw new GrantsFileException("expected one '->' before the principal")
  }

  def plan(desired: Seq[Grant], current: GrantSource): GrantPlan = {
    val managed = desired.map(_.securable).distinct
    val existing = managed.flatMap(current.grantsOn).distinct
    val wanted = desired.toSet
    GrantPlan(
      toGrant = desired.filterNot(existing.toSet.contains),
      toRevoke = existing.filterNot(wanted.contains))
  }

  /** Runs the plan's statements; returns them. */
  def apply(plan: GrantPlan, run: String => Unit): Seq[String] = {
    plan.statements.foreach(run)
    plan.statements
  }

  def apply(plan: GrantPlan, spark: SparkSession): Seq[String] = apply(plan, (sql: String) => { spark.sql(sql); () })
}
