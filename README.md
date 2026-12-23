# catobyte_databricks

**A plug-and-play Scala kit for the hard problems of Databricks pipelines.**

[![ci](https://github.com/cato-byte/catobyte_databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/cato-byte/catobyte_databricks/actions/workflows/ci.yml)

Every Databricks project meets the same problems: MERGE failing on duplicate keys, late events
overwriting newer data, full reloads where an incremental read would do, dirty rows breaking a
pipeline, slow jobs nobody notices getting slower, and permissions set by hand in the UI. This kit
solves them once, with tested code, in a few lines per pipeline.

Scala 2.13 · Spark 4.1 · Delta Lake 4.1 · Databricks Runtime 18 (JDK 21) · Unity Catalog

| Module | Problem | Solution |
|---|---|---|
| `delta` | MERGE fails: "multiple source rows matched" | `SafeMerge` keeps the latest row per key, or names the ambiguous keys |
| | A late event overwrites a newer state | `SafeMerge(ignoreOlder = true)` updates and deletes only with newer rows |
| | Each run rewrites unchanged rows | `SafeMerge` updates only rows that changed (null-safe) |
| | Two jobs write the same table: `ConcurrentAppendException` | Retry with exponential backoff and jitter, on write conflicts only |
| | History of a dimension | `Scd2Merge`: SCD type 2 in one MERGE, type 1 columns, late changes counted |
| | Full reloads | `IncrementalReader`: Change Data Feed with a checkpoint table, exactly the versions not yet processed |
| | Small files, no VACUUM, tiny partitions | `TableHealth`: advice from DESCRIBE DETAIL and the table history; runs OPTIMIZE and VACUUM |
| `quality` | Dirty rows break the pipeline, or worse, reach gold | `Contract`: schema check, rules with QUARANTINE, WARN or FAIL, one pass over the data |
| | Bad rows are lost | `Quarantine`: one Delta table for all contracts, each row as JSON with the rules it broke |
| `perf` | Costly plans found in production | `PlanGuard`: cartesian products, nested loop joins, Python UDFs, full partition scans, single-partition windows, too many shuffles; fails a test |
| | "Stuck at 199/200 tasks" | `KeySkew`: the keys that hold most rows, with advice |
| | Jobs getting slower, or costing more | `JobReport`: durations, regressions and list-price cost per job from `system.lakeflow` and `system.billing` |
| `governance` | Permissions set by hand, never reviewed | `GrantsAsCode`: Unity Catalog grants in a text file in Git; plan, review, apply; revokes what is not declared |
| | Personal data nobody knows about | `PiiScanner`: email, phone, IBAN, payment card, Swiss AHV number (with check digits); writes the tag and column mask SQL |
| `testkit` | Spark tests are slow and heavy | A Delta-enabled local Spark sized for laptops and CI, and DataFrame assertions |

## Example: an insurance claims pipeline

[examples/claims-pipeline](examples/claims-pipeline) is a medallion pipeline for insurance claims,
deployed as Databricks jobs by the bundle in [databricks.yml](databricks.yml):

```
bronze_claims (CDF on) ──► IncrementalReader ──► Contract ──► SafeMerge(ignoreOlder) ──► silver_claims
                                                     └──► Quarantine ──► quarantine
bronze_policyholders ──► Scd2Merge (canton, risk class) ──► dim_policyholder
silver_claims ⋈ dim_policyholder (version valid at the claim's time) ──► PlanGuard ──► gold_claims_by_canton
TableHealth.maintain(silver_claims)
```

```scala
val reader = IncrementalReader(bronzeClaims, consumer = "silver_claims")
reader.read().foreach { batch =>
  val checked = claimsContract.check(events(batch))   // the inserted rows of the change feed
  Quarantine.write(checked, quarantine, runId)
  SafeMerge(silverClaims, keys = Seq("claim_id"), orderBy = Some("event_time"),
            ignoreOlder = true, deleteWhen = Some("s.op = 'D'")).run(checked.valid)
  reader.commit(batch)
}
```

Its tests run two batches end to end: duplicates resolved, negative amounts and missing
policyholders quarantined, a deleted claim removed, a late event ignored, and a claim made after a
policyholder moved counted in their new canton.

## Install

The modules are on GitHub Packages (`co.catobyte.databricks`, version `0.1.0`):

```xml
<repository>
  <id>github</id>
  <url>https://maven.pkg.github.com/cato-byte/catobyte_databricks</url>
</repository>

<dependency>
  <groupId>co.catobyte.databricks</groupId>
  <artifactId>catobyte-databricks-delta</artifactId>   <!-- or -quality, -perf, -governance, -testkit -->
  <version>0.1.0</version>
</dependency>
```

Spark and Delta are `provided`: the cluster has them. Build one jar with your job and the kit
inside, as the example does with the shade plugin.

## Deploy

| File | What it does |
|---|---|
| [databricks.yml](databricks.yml), [bundle/resources/jobs.yml](bundle/resources/jobs.yml) | Asset Bundle: builds the jar, deploys the `claims-pipeline` and `apply-grants` jobs, targets `dev` and `prod` |
| [bundle/grants.txt](bundle/grants.txt) | The Unity Catalog grants, checked by a unit test on every pull request |
| [.github/workflows/deploy.yml](.github/workflows/deploy.yml) | GitHub Actions: tests, then `bundle validate`, `deploy`, and the grants job (OAuth service principal) |
| [azure-pipelines.yml](azure-pipelines.yml) | The same for Azure DevOps: tests, then dev, then prod behind an environment approval |

CI runs the tests and checks the grants file; the deployment pipelines need a workspace and its
secrets, so they run only when triggered.

## Design notes

- **Access mode.** Tested on classic Spark, as on a dedicated (single user) cluster, where JAR
  tasks run. Standard access mode uses Spark Connect: not tested yet (see the issues), and
  `PlanGuard` needs the classic API to read the physical plan.
- **One pass over the data.** `Contract` evaluates all rules in one projection and counts them in one
  aggregation; `valid` and `quarantined` stay lazy.
- **Deterministic retries.** `SafeMerge` persists its deduplicated source, so a retry after a write
  conflict merges exactly the same rows.
- **Exactly-once with CDF.** The batch's last version is pinned when read; the checkpoint moves only
  after the write, with a check that no other run moved it first.
- **System tables.** A run longer than an hour has one row per hour in `job_run_timeline`: the
  reports rebuild each run from its slices. The SQL lives in the jar, for dashboards too.

## Tests

69 tests, run locally on a small Spark (`local[2]`, 1 GB heap) and in CI on JDK 21:

```bash
mvn verify
```

## Roadmap

See the [issues](https://github.com/cato-byte/catobyte_databricks/issues): liquid clustering
advisor, AI/BI dashboard as code, ABAC policies, a Spark Connect test suite, Auto Loader helpers,
Lakeflow Declarative Pipelines expectations, cost alerts.

## Related kits

- [catobyte_kafka](https://github.com/cato-byte/catobyte_kafka): Kafka Streams and exactly-once sinks, in Java.
- [catobyte_dwh](https://github.com/cato-byte/catobyte_dwh): a metadata-driven Oracle data-warehouse loader, in PL/SQL.
