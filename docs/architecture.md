# Architecture — a local snapshot protocol

## Dataflow

```mermaid
flowchart LR
    A[Bounded synthetic JSON batch] --> B[Strict normalization and unique-order checks]
    B --> C[Owned staging: real date-partitioned Parquet]
    C --> D[Validate schema, rows, hashes and manifest]
    D --> E[Publish immutable data and snapshot manifest]
    E --> F[Atomic CURRENT replacement]
    F --> G[Selected committed snapshot]
    G --> H[Exact validated inventory to Arrow table]
    H --> I[Fixed DuckDB reports with external access disabled]
```

The protocol preserves actual Parquet files and versioned manifests. It is a
small local educational implementation, not a compatible Apache Iceberg or Delta
Lake format. There is no distributed transaction coordinator or production ACID
certification.

## Owned warehouse and version identity

Initialization creates a new warehouse with a recognizable format/version marker,
`WAREHOUSE.json`, a persistent `.lock`, `CURRENT`, and `data`, `snapshots` and
`.staging` directories. Snapshot 0 is the empty genesis state. Each successful new
batch creates the next committed snapshot while retaining prior files and metadata.

Snapshot manifests bind their parent relationship and cumulative inventory to
specific immutable files and SHA-256 hashes. `CURRENT` identifies the committed
head. A historical selection must belong to that head's validated parent chain;
merely placing a manifest file in the snapshots directory does not commit it or
make its ID queryable. Paths must satisfy owned relative-inventory validation.
A data file has the deterministic form
`data/<batch-id>/date=YYYY-MM-DD/part-000.parquet`; manifests use zero-padded names
such as `snapshots/000001.json`. `CURRENT` stores a snapshot ID and manifest hash,
and each child manifest binds its parent hash while preserving all earlier batch
and file declarations unchanged.

## Data schema and bounded arithmetic

Input records have exactly `order_id`, `occurred_at`, `category`, `quantity` and
`unit_cents`. Canonical UTC timestamps are limited to whole seconds in years
2000–2099. Category normalization produces bounded lowercase ASCII text. Quantities
are integers in `1..10000`, unit prices in `0..100000000`, and boolean/floating-point
numeric substitutes are invalid.

The engine derives UTC date and integer revenue before partitioning. With at most
10,000 accumulated records, per-row revenue is at most 1,000,000,000,000 cents and
total revenue at most 10,000,000,000,000,000 cents, within signed 64-bit range.
PyArrow writes non-null `order_id`/`category` strings, `occurred_at` as
`timestamp[us, UTC]`, `order_date` as `date32`, and `quantity`, `unit_cents` and
`revenue_cents` as `int64`;
Parquet metadata and actual decoded rows must match the validated declarations.

A batch contains 1–1,000 records across at most 8 dates. A warehouse retains at most
20 batches, 10,000 records and 160 data files. Date partitioning and row ordering
are deterministic. A normalized batch hash supports exact replay independent of
irrelevant source formatting. Conflicting batch reuse and order IDs already present
in the accumulated snapshot are rejected rather than appended twice.

## Publication and crash windows

A cooperating writer holds the local warehouse lock while validating existing
state and preparing an append. The protocol stages real Parquet files in owned
temporary state, validates their content and complete proposed metadata, publishes
new immutable data and a snapshot manifest, and finally replaces `CURRENT`
atomically. Published historical data is never overwritten.

These are distinct filesystem steps, so their intermediate states matter:

| Interruption point | Observable policy |
| --- | --- |
| Before publication, during owned staging | The earlier committed snapshot remains current; handled staging failures clean only their owned staging work |
| Data/manifest published before `CURRENT` changes | Preserve uncommitted files as orphans; earlier committed snapshots remain readable; block new appends and default whole-warehouse verification |
| `CURRENT` replaced but caller has not received success | Publication may already be committed; inspect the current chain before retrying rather than assuming rollback |

The explicit `staged` and `before_current` fault hooks exercise defined failure
windows. A separate regression simulates temporary-directory cleanup failure
after CURRENT replacement: append reports the snapshot committed, the new data
remains queryable, and retained staging still blocks whole-warehouse verification.
The lock wrapper preserves protected-body and post-body I/O errors so the append
handler can distinguish committed-state cleanup failures from setup failures.
These checks do not reproduce every abrupt termination or power-loss outcome.
Unexpected owned staging residue and uncommitted publication require inspection;
there is no automatic orphan adoption, recovery, garbage collection or repair.
Orphan snapshot IDs are not valid time-travel targets. Exact replay is a batch
identity operation, not permission to adopt orphan metadata.

The persistent lock uses nonblocking POSIX `flock`: history and default whole-
warehouse verification hold a shared lock, while appends hold an exclusive lock.
Conflicting operations fail immediately. Query and explicit snapshot verification
are lock-free after selecting the committed chain; immutability lets them retain
that snapshot while a cooperating append publishes a newer head. The lock
coordinates local cooperating processes. It cannot prevent a privileged
external process from editing files or guarantee distributed filesystem lock
semantics. A sequence of file publications and one atomic pointer update is not
a distributed transaction or production durability certification.

## Readers, verification and analytical execution

A reader selects one committed current or historical snapshot and validates its
inventory. It uses those exact paths, declared schemas and hashes. It does not
discover additional files through directory globs, a user-provided SQL expression
or a network location. The snapshot choice remains fixed for that operation;
later appends do not add files to an already selected historical inventory.

For each listed file, the application hashes bounded bytes and decodes those same
bytes through a PyArrow `BufferReader`, avoiding path-based Parquet discovery. It
checks exact column schema, non-null values, row-group bounds, whole-second native
timestamps, derived dates/revenue, normalized categories, partition dates and
sorted order IDs. It reconciles global ID uniqueness, row totals and every batch
content fingerprint. Fractional microseconds are rejected before timestamp
formatting; they are not truncated. The application combines this validated
Parquet inventory into an Arrow table, then
registers that table with DuckDB. Fixed `summary`, `daily`, `category` and `top`
queries perform the analytical aggregation. One thread, a 128 MB engine memory
setting and an empty temporary directory disable spill for these bounded reports;
this is not a Python/Arrow process memory limit. The connection closes after each
report. DuckDB external access and extension
loading are disabled, and callers cannot submit arbitrary SQL. This makes actual
Parquet storage and actual DuckDB computation separate, inspectable stages.

Default whole-warehouse verification rejects uncommitted orphan state. Explicit
`verify(snapshot=ID)` checks the selected committed snapshot and allows inspection
of intact historical data despite unrelated orphan publication. Queries likewise
require their selected inventory to be valid. Corrupt files, malformed committed
manifests and mismatched hashes fail closed; files are not silently skipped.

Hashes identify discrepancies against metadata, not authenticated provenance. The
warehouse remains a trusted local plaintext laboratory. Logical row/file/batch
caps constrain work but do not reserve operating-system memory or establish a
throughput benchmark. Offline compaction into a new snapshot preserving old
snapshot readability is **reserved and unimplemented**.
