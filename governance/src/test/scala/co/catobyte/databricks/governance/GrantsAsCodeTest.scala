package co.catobyte.databricks.governance

import co.catobyte.databricks.testkit.SparkSuite

class GrantsAsCodeTest extends SparkSuite {

  private val file =
    """# Who can read and write the claims data.
      |SCHEMA main.claims         USE SCHEMA, SELECT   -> data-analysts
      |TABLE  main.claims.silver  SELECT,  modify      -> claims-engineers   # case and spaces do not matter
      |""".stripMargin

  private val schema = Securable("SCHEMA", "main.claims")
  private val silver = Securable("TABLE", "main.claims.silver")

  /** A catalog in memory, standing for Unity Catalog. */
  private def catalog(grants: Grant*): GrantSource = (s: Securable) => grants.filter(_.securable == s)

  test("the file is read into one grant per privilege") {
    assert(GrantsAsCode.parse(file) == Seq(
      Grant(schema, "USE SCHEMA", "data-analysts"),
      Grant(schema, "SELECT", "data-analysts"),
      Grant(silver, "SELECT", "claims-engineers"),
      Grant(silver, "MODIFY", "claims-engineers")))
  }

  test("errors give the line: unknown privilege, missing principal, odd names") {
    val privilege = intercept[GrantsFileException](GrantsAsCode.parse("\nTABLE main.a.b SELEC -> x"))
    assert(privilege.getMessage == "line 2: unknown privilege SELEC")
    assert(intercept[GrantsFileException](GrantsAsCode.parse("TABLE main.a.b SELECT x")).getMessage.startsWith("line 1"))
    assert(intercept[GrantsFileException](GrantsAsCode.parse("TABLE main.a;b SELECT -> x")).getMessage.contains("not a plain object name"))
    assert(intercept[GrantsFileException](GrantsAsCode.parse("VIEWS main.a.b SELECT -> x")).getMessage.contains("unknown securable kind"))
  }

  test("the plan adds what is missing and revokes what is not declared, on managed objects only") {
    val other = Securable("TABLE", "main.claims.gold")
    val current = catalog(
      Grant(schema, "USE SCHEMA", "data-analysts"),
      Grant(silver, "SELECT", "claims-engineers"),
      Grant(silver, "SELECT", "former-intern"),
      Grant(other, "SELECT", "finance"))

    val plan = GrantsAsCode.plan(GrantsAsCode.parse(file), current)

    assert(plan.statements == Seq(
      "GRANT SELECT ON SCHEMA `main`.`claims` TO `data-analysts`",
      "GRANT MODIFY ON TABLE `main`.`claims`.`silver` TO `claims-engineers`",
      "REVOKE SELECT ON TABLE `main`.`claims`.`silver` FROM `former-intern`"))
  }

  test("applying the plan, then planning again, finds nothing to do") {
    var state = Set(Grant(silver, "SELECT", "former-intern"))
    val source: GrantSource = (s: Securable) => state.filter(_.securable == s).toSeq
    val desired = GrantsAsCode.parse(file)

    val plan = GrantsAsCode.plan(desired, source)
    state = state -- plan.toRevoke ++ plan.toGrant

    assert(GrantsAsCode.plan(desired, source).isEmpty)
    assert(GrantsAsCode.plan(desired, source).summary == "grants are up to date")
  }

  test("SHOW GRANTS output: inherited grants and ownership are left out") {
    val output = rows("Principal, ActionType, ObjectType, ObjectKey",
      """('claims-engineers', 'SELECT', 'TABLE', 'main.claims.silver'),
        |('claims-engineers', 'MODIFY', 'TABLE', '`main`.`claims`.`silver`'),
        |('data-analysts', 'SELECT', 'SCHEMA', 'main.claims'),
        |('platform-team', 'OWN', 'TABLE', 'main.claims.silver')""".stripMargin)

    assert(UnityCatalogGrants.fromShowGrants(silver, output) == Seq(
      Grant(silver, "SELECT", "claims-engineers"),
      Grant(silver, "MODIFY", "claims-engineers")))
  }

  test("apply runs the statements in order: grants before revokes") {
    val plan = GrantPlan(Seq(Grant(silver, "SELECT", "new-team")), Seq(Grant(silver, "SELECT", "old-team")))
    val ran = scala.collection.mutable.Buffer[String]()
    GrantsAsCode.apply(plan, (sql: String) => ran += sql)
    assert(ran.toSeq == Seq(
      "GRANT SELECT ON TABLE `main`.`claims`.`silver` TO `new-team`",
      "REVOKE SELECT ON TABLE `main`.`claims`.`silver` FROM `old-team`"))
  }
}
