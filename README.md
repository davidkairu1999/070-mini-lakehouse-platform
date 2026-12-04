# Project 070 — Mini Lakehouse Platform

A bounded local lakehouse laboratory using real Apache Parquet files written with
PyArrow and predefined analytical reports executed by DuckDB. Immutable data and
versioned manifests preserve snapshot history; a current-snapshot reference selects
the latest published state. File hashes and strict inventory validation make
corruption visible before querying.

This Level 7 capstone implements a small educational metadata protocol. It is not
an Apache Iceberg or Delta Lake implementation and makes no production ACID or
distributed-writer claim. Personal documentation review, code walkthrough and
independent practice remain **Pending**.

## Install

Use Python 3.12 from this independent repository:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
.venv/bin/python -m pip check
.venv/bin/python -m lakehouse --help
```

Runtime dependencies are pinned to PyArrow 26.0.1 and DuckDB 2.0.1; development tools
are also pinned with hashes. The installed `lakehouse` command exposes the same
interface as `python -m lakehouse`.

## Initialize, append and query history

Create a fresh owned warehouse and two small synthetic source batches:

```sh
mkdir -p .scratch
LAKEHOUSE_PARENT="$(mktemp -d .scratch/manual.XXXXXX)"
.venv/bin/python -m lakehouse init --warehouse "$LAKEHOUSE_PARENT/warehouse"
cat > "$LAKEHOUSE_PARENT/first.json" <<'JSON'
[{"order_id":"o1","occurred_at":"2026-01-01T10:00:00Z","category":"Books","quantity":2,"unit_cents":125},{"order_id":"o2","occurred_at":"2026-01-02T10:00:00Z","category":"Office","quantity":1,"unit_cents":500}]
JSON
cat > "$LAKEHOUSE_PARENT/second.json" <<'JSON'
[{"order_id":"o3","occurred_at":"2026-01-01T12:00:00Z","category":"Books","quantity":3,"unit_cents":200}]
JSON
.venv/bin/python -m lakehouse append --warehouse "$LAKEHOUSE_PARENT/warehouse" --batch first --source "$LAKEHOUSE_PARENT/first.json"
.venv/bin/python -m lakehouse append --warehouse "$LAKEHOUSE_PARENT/warehouse" --batch second --source "$LAKEHOUSE_PARENT/second.json"
.venv/bin/python -m lakehouse append --warehouse "$LAKEHOUSE_PARENT/warehouse" --batch first --source "$LAKEHOUSE_PARENT/first.json"
.venv/bin/python -m lakehouse history --warehouse "$LAKEHOUSE_PARENT/warehouse"
.venv/bin/python -m lakehouse query --warehouse "$LAKEHOUSE_PARENT/warehouse" --report summary --snapshot 1
.venv/bin/python -m lakehouse query --warehouse "$LAKEHOUSE_PARENT/warehouse" --report summary
.venv/bin/python -m lakehouse query --warehouse "$LAKEHOUSE_PARENT/warehouse" --report daily
.venv/bin/python -m lakehouse query --warehouse "$LAKEHOUSE_PARENT/warehouse" --report category
.venv/bin/python -m lakehouse query --warehouse "$LAKEHOUSE_PARENT/warehouse" --report top --limit 5
.venv/bin/python -m lakehouse verify --warehouse "$LAKEHOUSE_PARENT/warehouse"
```

Initialization requires a new directory and creates empty snapshot 0. Each new
batch appends a snapshot while preserving earlier Parquet files and manifests.
For these manual records, snapshot 1 contains two orders totaling 750 cents;
snapshot 2 contains three totaling 1,350 cents. Omitting `--snapshot` selects the
committed current snapshot. An explicit ID must belong to its committed history.

The warehouse contains `WAREHOUSE.json`, `.lock`, `CURRENT`, `data/`, `snapshots/`
and `.staging/`. Ownership and format checks precede operations. The persistent
lock coordinates writers in this local workspace; it is not a distributed lock.
History and whole-warehouse verification use a shared lock; appends use an
exclusive lock. Contention fails immediately. Queries and explicitly selected
snapshot verification pin the current ancestry once and read immutable files
without holding that lock.

Run the complete installed demonstration separately:

```sh
.venv/bin/python scripts/demo.py
```

See the captured [demonstration](docs/demo.txt) and [verification](docs/verification.md)
for actual runtime evidence, including failed publication and corruption checks.
The captured installed run uses PyArrow 26.0.1 and DuckDB 2.0.1 with snapshots
0/1/2 and four real Parquet files. Its fixture differs from the small manual
example above: snapshot 1 has 3 orders, 7 units and 4,100 cents; snapshot 2 has
6 orders, 13 units and 7,950 cents. All four fixed reports match hand calculations.
The run verifies replay, corruption detection, pre-publication failure handling,
source/old-file preservation and cleanup of its owned temporary warehouses.

## Strict data and snapshot contracts

Source files contain a JSON array of 1–1,000 objects with exactly `order_id`,
`occurred_at`, `category`, `quantity` and `unit_cents`. Order identifiers must be
unique across the complete accumulated snapshot. Batch and order identifiers use
1–64 ASCII letters, digits, underscores or hyphens. Duplicate JSON keys, invalid
UTF-8, missing fields and extra fields are rejected. Timestamps use valid canonical
UTC seconds, `YYYY-MM-DDTHH:MM:SSZ`, in years 2000–2099. Categories normalize to a
lowercase ASCII form of 1–32 characters with collapsed whitespace. Quantity is
an integer in `1..10000`; unit cents
are integers in `0..100000000`. Booleans and floating-point monetary values fail.

The engine derives the UTC order date and exact integer revenue, partitions each
batch deterministically by date and writes actual Parquet with an explicit
non-null Arrow schema. Data files are immutable after publication. Each manifest
records a cumulative exact file inventory and hashes, with a parent snapshot
relationship. Historical queries use the selected snapshot's files and cannot
discover later files through directory globs.

| Parquet field | Physical Arrow type |
| --- | --- |
| `order_id`, `category` | `string` |
| `occurred_at` | `timestamp[us, UTC]` |
| `order_date` | `date32` |
| `quantity`, `unit_cents`, `revenue_cents` | `int64` |

Every column is non-null. Source JSON is capped at 256 KiB, each manifest at
128 KiB and each Parquet file at 1 MiB. Rows are sorted by order ID before hashing
and partition writing. The normalized batch hash and original source-byte hash
are distinct: formatting changes may change the latter without changing replay
identity.

Batch identity uses a hash of normalized input. Repeating an existing batch ID
with equivalent normalized content in an intact warehouse is a replay, with no
second append. Replay reports both the current snapshot and the original batch
snapshot; it does not rewind `CURRENT`. Reusing it
with conflicting content fails. Reusing an existing order ID in another batch also
fails. The warehouse supports at most 20 batches, 10,000 accumulated orders and
160 data files; each batch spans at most 8 UTC dates.

DuckDB executes only the predefined `summary`, `daily`, `category` and `top`
reports over a validated Arrow table. Responses identify the selected snapshot,
report, result rows and exact file paths used. `summary` returns order count, units
and revenue cents; `daily` and `category` group those totals by their named field.
`top` returns the highest-revenue orders with order-ID tie breaking and accepts
`--limit 1..100` (default 10). File reading and hash verification happen
before registration with DuckDB; the SQL engine does not receive a user path or
file glob. External access and extension loading are disabled. There is no public
arbitrary SQL interface, network source or unrelated-file query feature. DuckDB
uses one thread, a 128 MB engine memory setting and no temporary spill directory.
That setting does not bound the Python/Arrow process or reserve OS memory.

## Publication failures and verification

An append stages new data, validates it and its metadata, publishes immutable
data/manifest files, then atomically replaces `CURRENT`. The cooperating writer
lock prevents two appends from racing through this protocol. Publication errors
before the current reference changes preserve the earlier committed snapshot.
An error or process interruption after that change may leave publication committed
without a successful acknowledgement; inspect current history before retrying.
A post-commit cleanup error explicitly reports that the snapshot committed. A
regression test injects this failure, checks the new snapshot remains readable,
and requires whole-warehouse verification to reject retained staging residue.

The demonstration exposes two controlled fault points: `--fail-at staged` and
`--fail-at before_current`. A handled staging failure cleans only its owned staging
work. A failure after publishing files but before changing `CURRENT` preserves
uncommitted data and manifest files. Those orphan names remain visible in history;
they are never silently adopted, overwritten or selectable as committed snapshots.

Orphans block new appends and default whole-warehouse `verify`. Existing committed
snapshot queries and `verify --snapshot ID` remain available when their exact
inventory is intact. Corrupted selected files or malformed committed metadata
fail closed. There is no automatic orphan recovery or garbage collection; preserve
the state for inspection rather than editing `CURRENT` or deleting evidence.

SHA-256 and ownership markers detect mismatches against stored metadata; they do
not authenticate the warehouse against a privileged writer. The local lock relies
on cooperating processes and supported filesystem semantics. Tests of controlled
failure windows do not certify physical power-loss behavior. Logical resource caps
are not OS memory isolation or a performance guarantee.

## Complete quality checks

```sh
mkdir -p evidence .scratch/build-temp
.venv/bin/python -m pip check
.venv/bin/ruff check lakehouse tests scripts
.venv/bin/ruff format --check lakehouse tests scripts
.venv/bin/pytest --cov=lakehouse --cov-branch --cov-report=term-missing
.venv/bin/python -m pip_audit -r requirements-runtime.txt --require-hashes --disable-pip --format json --output evidence/runtime-audit.json
.venv/bin/python -m pip_audit -r requirements-dev.txt --require-hashes --disable-pip --format json --output evidence/tooling-audit.json
TMPDIR="$PWD/.scratch/build-temp" .venv/bin/python -m build --no-isolation
.venv/bin/python scripts/verify_wheel.py
.venv/bin/python scripts/demo.py > evidence/demo.txt
```

Read [architecture](docs/architecture.md), [verification](docs/verification.md),
[project report](docs/project-report.md) and [learning guide](docs/learning-guide.md).
The challenge to add offline compaction into a new snapshot while preserving
logical results and old snapshot readability is **reserved and unimplemented**.
