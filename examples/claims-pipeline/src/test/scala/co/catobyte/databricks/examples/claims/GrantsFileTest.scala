package co.catobyte.databricks.examples.claims

import java.nio.file.{Files, Path}

import co.catobyte.databricks.governance.{Grant, GrantSource, GrantsAsCode, Securable}
import org.scalatest.funsuite.AnyFunSuite

/** The grants file of the bundle is checked in CI, so that a typo fails the pull request, not the deployment. */
class GrantsFileTest extends AnyFunSuite {

  private val file = Seq(Path.of("bundle/grants.txt"), Path.of("../../bundle/grants.txt")).find(Files.exists(_)).get
  private val grants = GrantsAsCode.parse(Files.readString(file))

  test("the bundle's grants file is valid") {
    assert(grants.size == 9)
    assert(grants.contains(Grant(Securable("TABLE", "main.claims_demo.silver_claims"), "MODIFY", "claims-engineers")))
  }

  test("on an empty catalog, the plan grants everything and revokes nothing") {
    val empty: GrantSource = (_: Securable) => Nil
    val plan = GrantsAsCode.plan(grants, empty)
    assert(plan.toGrant.size == 9 && plan.toRevoke.isEmpty)
  }
}
