package co.catobyte.databricks.governance

import co.catobyte.databricks.testkit.SparkSuite

class PiiScannerTest extends SparkSuite {

  private lazy val policyholders = rows("id, contact, ahv, iban, card, phone, note, premium",
    """('p1', 'ana@example.ch',  '756.9217.0769.85', 'CH9300762011623852957',  '4111 1111 1111 1111', '+41 21 555 12 34', 'called back', 120.0D),
      |('p2', 'ben@example.fr',  '7561234567897',    'DE89370400440532013000', '5555555555554444',    '021 555 98 76',    'renewal',     90.0D),
      |('p3', NULL,              NULL,               NULL,                     NULL,                  NULL,               'no contact',  80.0D)""".stripMargin)

  test("each kind of personal data is recognised in its column; other columns are not reported") {
    val found = PiiScanner.scan(policyholders).map(f => f.column -> f.detector).toMap
    assert(found == Map(
      "contact" -> "email", "ahv" -> "swiss_ahv", "iban" -> "iban", "card" -> "payment_card", "phone" -> "phone"))
  }

  test("check digits avoid false positives: a wrong IBAN, card or AHV number is not recognised") {
    assert(Detectors.Iban.matches("CH9300762011623852957"))
    assert(!Detectors.Iban.matches("CH9300762011623852958"))
    assert(Detectors.PaymentCard.matches("4111-1111-1111-1111"))
    assert(!Detectors.PaymentCard.matches("4111111111111112"))
    assert(Detectors.SwissSocialSecurity.matches("756.1234.5678.97"))
    assert(!Detectors.SwissSocialSecurity.matches("756.1234.5678.90"))
    assert(!Detectors.Phone.matches("12345"))
  }

  test("a column is reported only if enough of its values are personal data") {
    val notes = rows("note", "('see ana@example.ch'), ('ok'), ('ok'), ('ana@example.ch')")
    assert(PiiScanner.scan(notes, minShare = 0.5).isEmpty)
    assert(PiiScanner.scan(notes, minShare = 0.25).map(_.share) == Seq(0.25))
  }

  test("tag and mask statements for Unity Catalog") {
    val findings = Seq(PiiFinding("contact", "email", 2, 2), PiiFinding("iban", "iban", 2, 2))
    assert(PiiScanner.tagStatements("main.crm.policyholders", findings) == Seq(
      "ALTER TABLE main.crm.policyholders ALTER COLUMN `contact` SET TAGS ('pii' = 'email')",
      "ALTER TABLE main.crm.policyholders ALTER COLUMN `iban` SET TAGS ('pii' = 'iban')"))

    val masks = PiiScanner.maskStatements("main.crm.policyholders", findings, "main.governance", "pii-readers")
    assert(masks.head ==
      "CREATE OR REPLACE FUNCTION main.governance.mask_email(value STRING) RETURNS STRING " +
        "RETURN CASE WHEN is_account_group_member('pii-readers') THEN value ELSE regexp_replace(value, '^[^@]+', '***') END")
    assert(masks.last == "ALTER TABLE main.crm.policyholders ALTER COLUMN `iban` SET MASK main.governance.mask_iban")
  }

  test("the mask expressions hide the data (checked with Spark SQL)") {
    def masked(detector: Detector, value: String): String =
      spark.sql(s"SELECT ${detector.mask} FROM VALUES ('$value') AS t(value)").head().getString(0)
    assert(masked(Detectors.Email, "ana@example.ch") == "***@example.ch")
    assert(masked(Detectors.Iban, "CH9300762011623852957") == "CH93 **** 2957")
    assert(masked(Detectors.PaymentCard, "4111 1111 1111 1111") == "**** 1111")
  }
}
