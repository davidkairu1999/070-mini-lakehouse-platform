"""Actual Parquet snapshots and fixed DuckDB reports over validated in-memory Arrow."""

import os
from datetime import date, datetime
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from .model import (
    INPUT_FIELDS,
    MAX_MANIFEST,
    MAX_PARQUET,
    SCHEMA_HASH,
    LakeError,
    canonical,
    digest,
    identifier,
    integer,
    manifest,
    normalize_row,
    now,
    physical,
    read_file,
    source_rows,
)
from .storage import initialize as initialize
from .storage import (
    load_chain,
    lock,
    refuse_unpublished,
    selected,
    unpublished,
    write_new,
)

SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string(), nullable=False),
        pa.field("occurred_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("order_date", pa.date32(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("quantity", pa.int64(), nullable=False),
        pa.field("unit_cents", pa.int64(), nullable=False),
        pa.field("revenue_cents", pa.int64(), nullable=False),
    ]
)


def _arrow(rows):
    return pa.Table.from_pylist(
        [
            {
                **row,
                "occurred_at": datetime.fromisoformat(row["occurred_at"]),
                "order_date": date.fromisoformat(row["order_date"]),
            }
            for row in rows
        ],
        schema=SCHEMA,
    )


def validate_inventory(root, snapshot, locations=None):
    """Hash and decode the same bounded bytes, without Parquet path discovery."""
    locations = locations or {}
    tables, by_path, all_rows = [], {}, []
    for item in snapshot["files"]:
        path = physical(locations.get(item["path"], root / item["path"]))
        if not path.is_relative_to(root):
            raise LakeError("data file escaped its owned warehouse")
        data = read_file(path, MAX_PARQUET)
        if (
            len(data) != item["byte_count"]
            or digest(data) != item["sha256"]
            or data[:4] != b"PAR1"
            or data[-4:] != b"PAR1"
        ):
            raise LakeError("Parquet file integrity mismatch")
        try:
            parquet = pq.ParquetFile(pa.BufferReader(data))
            metadata = parquet.metadata
            if (
                not parquet.schema_arrow.equals(SCHEMA, check_metadata=False)
                or metadata.num_rows != item["row_count"]
                or metadata.num_row_groups != 1
                or metadata.row_group(0).total_byte_size > 4194304
            ):
                raise LakeError("Parquet schema or bounded row metadata mismatch")
            table = parquet.read(use_threads=False)
            values = table.to_pylist()
        except LakeError:
            raise
        except Exception as exc:
            raise LakeError("Parquet decoding failed") from exc
        rows = []
        for value in values:
            if any(item is None for item in value.values()):
                raise LakeError("Parquet contains a null in the required schema")
            if value["occurred_at"].microsecond != 0:
                raise LakeError("Parquet timestamp violates whole-second schema")
            observed = {
                **value,
                "occurred_at": value["occurred_at"]
                .isoformat(timespec="seconds")
                .replace("+00:00", "Z"),
                "order_date": value["order_date"].isoformat(),
            }
            normalized = normalize_row({name: observed[name] for name in INPUT_FIELDS})
            if observed != normalized or normalized["order_date"] != item["date"]:
                raise LakeError("Parquet row or partition semantics mismatch")
            rows.append(normalized)
        if rows != sorted(rows, key=lambda row: row["order_id"]):
            raise LakeError("Parquet rows violate deterministic order")
        tables.append(table)
        by_path[item["path"]] = rows
        all_rows.extend(rows)
    if len(all_rows) != snapshot["row_count"] or len({row["order_id"] for row in all_rows}) != len(
        all_rows
    ):
        raise LakeError("snapshot row count or global order identity mismatch")
    for batch in snapshot["batches"]:
        rows = sorted(
            [row for path in batch["files"] for row in by_path[path]],
            key=lambda row: row["order_id"],
        )
        if len(rows) != batch["row_count"] or digest(canonical(rows)) != batch["content_sha256"]:
            raise LakeError("batch content fingerprint mismatch")
    table = pa.concat_tables(tables) if tables else pa.Table.from_pylist([], schema=SCHEMA)
    return table, all_rows


def _write_partitions(directory, batch_id, rows):
    files, locations = [], {}
    for day in sorted({row["order_date"] for row in rows}):
        relative = f"data/{batch_id}/date={day}/part-000.parquet"
        path = directory / relative
        path.parent.mkdir(parents=True)
        subset = [row for row in rows if row["order_date"] == day]
        pq.write_table(
            _arrow(subset),
            path,
            compression="zstd",
            version="2.6",
            row_group_size=1000,
            use_dictionary=False,
            write_statistics=True,
        )
        data = read_file(path, MAX_PARQUET)
        files.append(
            {
                "path": relative,
                "date": day,
                "row_count": len(subset),
                "byte_count": len(data),
                "sha256": digest(data),
            }
        )
        locations[relative] = path
    return files, locations


def append(warehouse, batch_id, source, fail_at=None):
    identifier(batch_id)
    if fail_at not in (None, "staged", "before_current"):
        raise LakeError("unknown publication failure point")
    rows, content_hash, source_hash = source_rows(source)
    published = False
    try:
        with lock(warehouse, exclusive=True) as root:
            root, pointer, pointer_bytes, chain, hashes = load_chain(root)
            previous = chain[pointer["snapshot_id"]]
            refuse_unpublished(root, previous)
            _table, old_rows = validate_inventory(root, previous)
            for index, batch in enumerate(previous["batches"], 1):
                if batch["batch_id"] == batch_id:
                    if batch["content_sha256"] != content_hash:
                        raise LakeError("conflicting batch identifier")
                    return {
                        "status": "replay",
                        "snapshot_id": previous["snapshot_id"],
                        "batch_snapshot": index,
                        "row_count": previous["row_count"],
                    }
            if previous["snapshot_id"] >= 20 or previous["row_count"] + len(rows) > 10000:
                raise LakeError("warehouse batch or total-row limit reached")
            if {row["order_id"] for row in old_rows} & {row["order_id"] for row in rows}:
                raise LakeError("order identifier already exists in committed data")
            number = previous["snapshot_id"] + 1
            with TemporaryDirectory(prefix="append-", dir=root / ".staging") as temporary:
                staging = physical(temporary)
                new_files, locations = _write_partitions(staging, batch_id, rows)
                new_batch = {
                    "batch_id": batch_id,
                    "content_sha256": content_hash,
                    "source_sha256": source_hash,
                    "row_count": len(rows),
                    "files": [item["path"] for item in new_files],
                }
                candidate = {
                    "format": "lakehouse-snapshot-1",
                    "warehouse_id": previous["warehouse_id"],
                    "snapshot_id": number,
                    "parent": number - 1,
                    "parent_sha256": hashes[number - 1],
                    "schema_sha256": SCHEMA_HASH,
                    "created_at": now(),
                    "row_count": previous["row_count"] + len(rows),
                    "batches": [*previous["batches"], new_batch],
                    "files": sorted(
                        [*previous["files"], *new_files], key=lambda item: item["path"]
                    ),
                }
                manifest(candidate, previous["warehouse_id"])
                validate_inventory(root, candidate, locations)
                manifest_bytes = canonical(candidate)
                if len(manifest_bytes) > MAX_MANIFEST:
                    raise LakeError("manifest byte limit exceeded")
                staged_manifest = staging / "snapshot.json"
                write_new(staged_manifest, manifest_bytes)
                if fail_at == "staged":
                    raise LakeError("injected staged failure; CURRENT is unchanged")
                destination = root / "data" / batch_id
                if destination.exists():
                    raise LakeError("data destination already exists")
                # Cooperating writers hold the same lock; every published batch is nonempty.
                os.rename(staging / "data" / batch_id, destination)
                published_manifest = root / f"snapshots/{number:06}.json"
                os.link(staged_manifest, published_manifest)  # Exclusive; never replace a manifest.
                staged_manifest.unlink()
                validate_inventory(root, candidate)
                if fail_at == "before_current":
                    raise LakeError("injected pre-CURRENT failure; unpublished files are preserved")
                if read_file(root / "CURRENT", 1024) != pointer_bytes:
                    raise LakeError("CURRENT changed outside the cooperating writer lock")
                next_pointer = staging / "CURRENT.next"
                write_new(
                    next_pointer,
                    canonical({"snapshot_id": number, "manifest_sha256": digest(manifest_bytes)}),
                )
                os.replace(next_pointer, root / "CURRENT")
                published = True
            return {
                "status": "committed",
                "snapshot_id": number,
                "row_count": candidate["row_count"],
                "file_count": len(candidate["files"]),
                "manifest_sha256": digest(manifest_bytes),
            }
    except OSError as exc:
        message = (
            "snapshot committed but cleanup failed; inspect CURRENT"
            if published
            else "publication failed before acknowledgement; inspect CURRENT and unpublished state"
        )
        raise LakeError(message) from exc
    except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError) as exc:
        raise LakeError("Parquet staging failed") from exc


def snapshots(warehouse):
    with lock(warehouse, exclusive=False):
        root, pointer, _raw, chain, hashes = load_chain(warehouse)
        return {
            "current": pointer["snapshot_id"],
            "snapshots": [
                {
                    "snapshot_id": number,
                    "parent": item["parent"],
                    "row_count": item["row_count"],
                    "file_count": len(item["files"]),
                    "batch_count": len(item["batches"]),
                    "manifest_sha256": hashes[number],
                }
                for number, item in sorted(chain.items())
            ],
            "unpublished": unpublished(root, chain[pointer["snapshot_id"]]),
        }


def _verification(warehouse, snapshot):
    root, pointer, _raw, chain, hashes = load_chain(warehouse)
    chosen = selected(chain, pointer, snapshot)
    validate_inventory(root, chosen)
    if snapshot is None:
        refuse_unpublished(root, chosen)
    return {
        "verified": True,
        "snapshot_id": chosen["snapshot_id"],
        "row_count": chosen["row_count"],
        "batch_count": len(chosen["batches"]),
        "file_count": len(chosen["files"]),
        "manifest_sha256": hashes[chosen["snapshot_id"]],
        "files": chosen["files"],
        "arrow_schema": str(SCHEMA),
        "engines": {"pyarrow": pa.__version__, "duckdb": duckdb.__version__},
    }


def verify(warehouse, snapshot=None):
    if snapshot is None:
        with lock(warehouse, exclusive=False):
            return _verification(warehouse, snapshot)
    return _verification(warehouse, snapshot)


REPORTS = {
    "summary": "SELECT COUNT(*) AS orders, COALESCE(SUM(quantity),0) AS units, "
    "COALESCE(SUM(revenue_cents),0) AS revenue_cents FROM orders",
    "daily": "SELECT order_date,COUNT(*) AS orders,SUM(quantity) AS units, "
    "SUM(revenue_cents) AS revenue_cents FROM orders GROUP BY order_date ORDER BY order_date",
    "category": "SELECT category,COUNT(*) AS orders,SUM(quantity) AS units, "
    "SUM(revenue_cents) AS revenue_cents FROM orders GROUP BY category ORDER BY category",
    "top": "SELECT order_id,order_date,category,revenue_cents FROM orders "
    "ORDER BY revenue_cents DESC,order_id LIMIT ?",
}


def query(warehouse, report="summary", snapshot=None, limit=10):
    if not isinstance(report, str) or report not in REPORTS:
        raise LakeError("unknown predefined report")
    integer(limit, 1, 100)
    root, pointer, _raw, chain, _hashes = load_chain(warehouse)
    chosen = selected(chain, pointer, snapshot)
    table, _rows = validate_inventory(root, chosen)
    connection = None
    try:
        connection = duckdb.connect(
            ":memory:",
            config={
                "threads": "1",
                "memory_limit": "128MB",
                "temp_directory": "",
                "autoload_known_extensions": "false",
                "autoinstall_known_extensions": "false",
                "allow_unsigned_extensions": "false",
            },
        )
        connection.execute("SET enable_external_access = false")
        connection.register("orders", table)
        result = connection.execute(REPORTS[report], [limit] if report == "top" else [])
        columns = [column[0] for column in result.description]
        values = [
            {
                name: value.isoformat() if isinstance(value, (date, datetime)) else value
                for name, value in zip(columns, row, strict=True)
            }
            for row in result.fetchall()
        ]
        return {
            "snapshot_id": chosen["snapshot_id"],
            "report": report,
            "rows": values,
            "files": [item["path"] for item in chosen["files"]],
        }
    except duckdb.Error as exc:
        raise LakeError("bounded DuckDB report failed") from exc
    finally:
        if connection is not None:
            connection.close()
