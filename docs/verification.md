# Verification

## Actual authoring checks

The local Python 3.12.2/macOS authoring run passed **115 tests in 7.17 seconds** using genuine **PyArrow 26.0.1** and **DuckDB 2.0.1**. Package coverage from that run measured **470/508 statements (92.52%)** and **159/192 branches (82.81%)**, or **89.86% combined**. A final focused test reached the actual 10,000-row warehouse boundary and passed in **3.71 seconds**. The complete suite now contains 116 cases; its final combined run is recorded by the release quality runner. Ruff lint and formatting passed for all eight test/helper files. Build, audit, clean installed-wheel and matching Linux CI evidence are recorded separately by the release process.

## Genuine Parquet and analytical results

Native tests inspect real Parquet file magic, metadata, schema and decoded rows through PyArrow. The exact nonnullable schema contains strings, integer quantities/prices/revenue, `timestamp[us, UTC]` event time and `date32` order date. Files follow deterministic batch/date partition paths and contain matching partition dates. Tests verify exact derived revenue, zero-priced orders, maximum supported per-row arithmetic and an actual eight-date/eight-file batch.

All four predefined reports execute through real DuckDB over the validated Arrow inventory. Hand-calculated first-snapshot results are three orders, six units and **350 cents**. After a second batch, the current snapshot contains five orders, twelve units and **1,250 cents**. Tests check complete daily, category and bounded top-order outputs, including deterministic ordering. Genesis queries execute successfully against an empty typed table.

The suite appends twenty actual batches and rejects the next append without changing any snapshot or file. A separate native test appends ten batches of 1,000 rows, queries exactly 10,000 orders/units/cents, and rejects the next row atomically. These are correctness boundary checks, not performance benchmarks or production-scale claims.

## Immutable snapshots and reader isolation

Historical queries preserve earlier results while current queries see the appended batch. Earlier Parquet files and snapshot manifests retain their bytes, inodes and modification times. Reordering source rows and changing category capitalization/spacing produces an exact normalized batch replay without new files or snapshots. Conflicting batch content, duplicate order IDs and conflicting order-ID reuse reject the append without changing the warehouse.

A real reader thread pauses immediately after selecting snapshot one. The main thread then completes another native append and advances `CURRENT` to snapshot two. After release, the reader still returns snapshot one's exact inventory and 350-cent result; a subsequent query sees snapshot two and 1,250 cents. This verifies a pinned read across an actual cooperating publication, rather than substituting a mocked data reader.

Queries read only the validated inventory for the selected committed snapshot. Unregistered invalid Parquet bytes and an invalid unpublished JSON manifest are listed as unexpected/unpublished names, remain untouched and do not become query inputs. A corrupted file belonging only to a newer committed snapshot prevents that snapshot's query while the older selected snapshot remains readable and explicitly verifiable. Committed ancestry metadata is still validated before selecting a historical inventory.

## Publication failures and preserved evidence

A staged failure cleans the owned temporary staging area, leaves `CURRENT` and published contents unchanged, and allows the same batch to be retried successfully. A failure after data/manifest publication but before `CURRENT` replacement leaves the previous committed snapshot readable and preserves the unpublished data and manifest. Default verification and future appends fail closed until that state is inspected; explicit verification of the older committed snapshot succeeds. An unpublished snapshot is never selected or adopted automatically.

A focused exceptional-path test injects a temporary-directory cleanup error after a real successful `CURRENT` replacement. The API reports that the snapshot committed but cleanup failed. The new snapshot remains queryable with correct native results, explicit snapshot verification succeeds, and retained staging causes default verification to fail. The fixture later cleans its own retained temporary directory; that teardown is not an application recovery feature. The test does not label this postcommit outcome as rollback.

An actual held `flock` rejects a competing append and default verifier without changing warehouse files. The lock assumes cooperating local processes; it does not provide distributed-writer coordination or protection against a malicious same-user process replacing files.

## Integrity checks beyond outer hashes

Tests corrupt committed data through byte changes, removal, oversizing, hardlinks and symlinks. Verification, query and attempted append all reject those states without repair writes. Separate fixtures recompute the edited manifest hash and `CURRENT` fingerprint deliberately, so deeper checks must detect invalid parent linkage, row totals, batch content hashes, inventory paths, timestamps, ownership, schema identifiers and duplicate file entries.

Native corruption fixtures also rewrite actual Parquet files and update their recorded byte counts/hashes. Incorrect derived revenue/date, nullable schema changes, multiple row groups and malformed native payloads are still rejected. Child manifests must preserve prior file inventory entries and batch records unchanged. These tests distinguish schema/semantic/ancestry validation from merely noticing that a checksum changed.

Hashes establish integrity under the cooperating local-owner model; they do not authenticate an owner who can consistently rewrite all metadata and data. The protocol is a bounded educational snapshot design, not a compatible implementation of Apache Iceberg or Delta Lake and not production ACID certification or a power-loss guarantee.

## Input, ownership and CLI checks

Input tests reject missing/unknown fields, duplicate batch-local IDs, invalid stable identifiers, invalid UTC calendar/format/year values, unsupported categories, boolean/fractional/noninteger quantities or prices, range violations, more than 1,000 records and more than eight dates. Invalid JSON, duplicate keys, nonfinite values, excessive numeric tokens, invalid UTF-8 and unpaired surrogate fields fail with controlled errors. Warehouse and source fingerprints remain unchanged after rejected admission.

Initialization refuses existing/unrelated directories and missing parents. Owned reads reject invalid markers/pointers, missing ownership metadata and aliased warehouse/data/staging directories. Missing-warehouse reads do not create a new warehouse. The selected-file reader rejects nonregular and oversized sources; an actual FIFO passed to a CLI child is rejected without waiting for a writer.

Independent CLI processes initialize, append, inject staged failure, reopen/retry, query historical and current snapshots, replay an older batch, inspect history and verify native files. Another actual CLI run exercises pre-`CURRENT` interruption and preserves unpublished evidence while committed queries remain available. Source bytes, inodes and modification times are preserved. Success exits `0`; controlled integrity/publication/input failures exit `2` with JSON errors and no traceback. CLI integration subprocesses have 15-second outer deadlines.

## Demonstration and evidence boundaries

`scripts/demo.py` drives the installed package and captures actual synthetic output in `docs/demo.txt`. Consult that transcript and the final release evidence for measured outcomes rather than assuming success from script existence. The application exposes predefined reports only; it does not accept arbitrary SQL, discover unrelated data files or query external network sources.

No containers, broker, cloud service or credentials are required. Image scanning is not applicable. The release records Python dependency audit results, which do not establish a complete security assessment of every native library bundled with PyArrow or DuckDB. Data/metadata bounds and native query settings keep the trusted synthetic workload small; native memory settings are not an operating-system sandbox.

Offline compaction remains unimplemented. Documentation review, personal code walkthrough and independent practice remain **Pending**.

## Recorded authoring verification — 2026-12-03 (America/New_York)

The full quality runner passed: Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel demonstration.

- Tests: 116 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 470/508 (92.52%).
- Branches: 159/192 (82.81%).
- Combined coverage: 89.86%.
- Dependency audit: 41 distributions, 0 known findings at audit time.
- Installed wheel: verified package import from isolated environment; real synthetic demo passed; temporary wheel environment removed.

Machine-readable measurements: [quality.json](quality.json). Actual captured demonstration: [demo.txt](demo.txt). This authoring evidence is distinct from Linux GitHub Actions; the batch release checkpoint records the matching published SHA and successful CI run. Dependency audit coverage does not constitute a complete native-library or container image security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
