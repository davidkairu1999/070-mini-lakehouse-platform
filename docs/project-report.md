# Project 070 — Mini Lakehouse Platform

## Implementation scope

A local educational lakehouse uses actual Parquet files and DuckDB analytics.
Versioned manifests identify immutable partition files, file-integrity hashes and
snapshot metadata. Appended batches publish new snapshots while preserving
historical data and time-travel queries.

## Engineering decisions

Publication stages and validates new data before changing the current-snapshot
reference. Readers select a snapshot and use its exact validated file inventory.
The interface exposes predefined reports rather than arbitrary SQL, network
sources or unrelated filesystem paths. A cooperating local writer lock serializes
append operations.

## Verification evidence

The captured [demonstration](demo.txt) runs the installed CLI in separate Python
3.12.2 processes on macOS with actual PyArrow 26.0.1 and DuckDB 2.0.1. It publishes
snapshots 0/1/2 and four genuine Parquet files, checking file magic, native Arrow
schema and hashes. Historical snapshot 1 returns 3 orders, 7 units and 4,100 cents;
latest snapshot 2 returns 6 orders, 13 units and 7,950 cents. Summary, daily,
category and top-order results match hand calculations.

Exact batch replay preserves the current head, and conflicting reuse fails. In a
separate owned corrupted copy, a damaged later file makes latest queries and
verification fail while historical snapshot 1 stays readable from its own exact
inventory. A staged failure cleans its temporary work. A failure before CURRENT
advances leaves head 2 and prior files intact, preserves uncommitted batch-3 data
and snapshot metadata, and rejects new appends, whole verification and selection
of uncommitted snapshot 3. Source bytes/mtimes and old published files are preserved;
the demonstration removes its owned temporary warehouses after inspection.

A separate executed regression injects cleanup failure after CURRENT publication.
It requires a truthful committed-state diagnostic, readable new-snapshot queries
and explicit verification, plus whole-warehouse rejection of leftover staging.
This tests acknowledgement and inspection behavior, not physical power loss.
Automated measurements are recorded in [verification](verification.md); matching
published CI belongs to release evidence. No benchmark or production-reliability
claim is inferred from these local results.

## Limits

This is a bounded local metadata protocol for synthetic data. It is not compatible
with Apache Iceberg or Delta Lake, does not support distributed writers and claims
no production ACID certification. Hashes and ownership markers provide local
integrity checks rather than authenticated provenance against a privileged writer.
Logical resource caps do not establish an operating-system memory guarantee.

## Draft résumé evidence

Built a local Parquet/DuckDB lakehouse laboratory with immutable partition files,
versioned snapshot manifests, file-integrity checks, staged append publication,
historical queries and predefined analytics. Adapt this draft using only measured
verification evidence.

## Personal learning

Documentation review, personal code walkthrough and independent practice remain
**Pending**. Offline compaction into a new snapshot that preserves logical results
and the readability of prior snapshots is **reserved and unimplemented**.
Publication does not imply learning completion.
