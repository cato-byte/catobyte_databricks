# Changelog

All notable changes to this project. Versions follow [semantic versioning](https://semver.org).

## [0.1.0] - 2026-12-23

First release, for Databricks Runtime 18 (Spark 4.1, Scala 2.13, Delta Lake 4.1, JDK 21).

### Added
- `delta`: `SafeMerge` (deduplication, null keys refused, update only if changed, deletes,
  out-of-order protection, target pruning, retries on write conflicts), `Scd2Merge`,
  `IncrementalReader` with Change Data Feed and a checkpoint table, `TableHealth` with OPTIMIZE,
  VACUUM, deletion vector and liquid clustering advice.
- `quality`: data contracts with schema checks and QUARANTINE, WARN and FAIL rules; quarantine table.
- `perf`: `PlanGuard` plan checks, `KeySkew`, job duration, regression and cost reports from system tables.
- `governance`: Unity Catalog grants as code, PII detection with check digits, tag and column mask SQL.
- `testkit`: local Delta-enabled Spark for tests.
- Insurance claims example, Asset Bundle, GitHub Actions and Azure DevOps deployment pipelines.
- 69 tests; releases to GitHub Packages.
