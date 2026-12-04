"""Hash, schema, semantic and ancestry failures reject reads without repair writes."""

import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from support import SECOND, file_evidence, fingerprints, order, source
from test_parquet import EXPECTED_SCHEMA

from lakehouse import LakeError, append, initialize, query, verify


def setup_snapshot(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    append(warehouse, "batch-one", source(tmp_path))
    return warehouse


def manifest(warehouse, number=1):
    return json.loads((warehouse / "snapshots" / f"{number:06}.json").read_text())


def rewrite_current_manifest(warehouse, value):
    """Recompute outer fingerprints to exercise deeper semantic checks deliberately."""
    pointer = json.loads((warehouse / "CURRENT").read_text())
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    (warehouse / "snapshots" / f"{pointer['snapshot_id']:06}.json").write_bytes(encoded)
    pointer["manifest_sha256"] = hashlib.sha256(encoded).hexdigest()
    (warehouse / "CURRENT").write_text(json.dumps(pointer, sort_keys=True, separators=(",", ":")))


def update_file_fingerprint(warehouse, value, entry):
    path = warehouse / entry["path"]
    entry["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    entry["byte_count"] = path.stat().st_size
    rewrite_current_manifest(warehouse, value)


@pytest.mark.parametrize("fault", ["bytes", "missing", "hardlink", "symlink", "oversized"])
def test_corrupt_committed_file_rejects_verify_query_and_append_without_writes(tmp_path, fault):
    warehouse = setup_snapshot(tmp_path)
    path = warehouse / manifest(warehouse)["files"][0]["path"]
    if fault == "bytes":
        data = bytearray(path.read_bytes())
        data[len(data) // 2] ^= 1
        path.write_bytes(data)
    elif fault == "missing":
        path.unlink()
    elif fault == "hardlink":
        (tmp_path / "alias.parquet").hardlink_to(path)
    elif fault == "symlink":
        moved = tmp_path / "moved.parquet"
        path.rename(moved)
        path.symlink_to(moved)
    else:
        path.write_bytes(b"x" * 1048577)
    next_source = source(tmp_path, [order("new")], "next.json")
    before = fingerprints(warehouse)
    for operation in (
        lambda: verify(warehouse),
        lambda: query(warehouse),
        lambda: append(warehouse, "next", next_source),
    ):
        with pytest.raises(LakeError):
            operation()
        assert fingerprints(warehouse) == before


@pytest.mark.parametrize(
    "fault",
    [
        "parent_hash",
        "row_count",
        "batch_hash",
        "unsafe_path",
        "created_at",
        "owner",
        "schema",
        "duplicate_file",
    ],
)
def test_manifest_semantics_checked_even_with_recomputed_current_fingerprint(tmp_path, fault):
    warehouse = setup_snapshot(tmp_path)
    value = manifest(warehouse)
    if fault == "parent_hash":
        value["parent_sha256"] = "0" * 64
    elif fault == "row_count":
        value["row_count"] += 1
    elif fault == "batch_hash":
        value["batches"][0]["content_sha256"] = "0" * 64
    elif fault == "unsafe_path":
        value["files"][0]["path"] = "../outside.parquet"
    elif fault == "created_at":
        value["created_at"] = "2025-02-30T00:00:00.000000Z"
    elif fault == "owner":
        value["warehouse_id"] = "0" * 32
    elif fault == "schema":
        value["schema_sha256"] = "0" * 64
    else:
        value["files"].append(dict(value["files"][0]))
    rewrite_current_manifest(warehouse, value)
    before = fingerprints(warehouse)
    with pytest.raises(LakeError):
        verify(warehouse)
    assert fingerprints(warehouse) == before
    with pytest.raises(LakeError):
        query(warehouse)
    assert fingerprints(warehouse) == before


@pytest.mark.parametrize(
    "fault",
    ["derived_revenue", "derived_date", "nullable_schema", "two_row_groups", "invalid_parquet"],
)
def test_native_parquet_schema_and_row_semantics_checked_beyond_file_hash(tmp_path, fault):
    warehouse = setup_snapshot(tmp_path)
    value = manifest(warehouse)
    entry = value["files"][0]
    path = warehouse / entry["path"]
    reader = pq.ParquetFile(path)
    try:
        rows = reader.read().to_pylist()
    finally:
        reader.close()
    if fault == "invalid_parquet":
        path.write_bytes(b"PAR1" + b"invalid native payload" + b"PAR1")
    else:
        schema = EXPECTED_SCHEMA
        if fault == "derived_revenue":
            rows[0]["revenue_cents"] += 1
        elif fault == "derived_date":
            rows[0]["order_date"] = rows[0]["order_date"].replace(day=3)
        elif fault == "nullable_schema":
            schema = pa.schema(
                [pa.field(field.name, field.type, nullable=True) for field in schema]
            )
        pq.write_table(
            pa.Table.from_pylist(rows, schema=schema),
            path,
            row_group_size=1 if fault == "two_row_groups" else 1000,
        )
    update_file_fingerprint(warehouse, value, entry)
    before = fingerprints(warehouse)
    with pytest.raises(LakeError, match="Parquet"):
        verify(warehouse)
    assert fingerprints(warehouse) == before


@pytest.mark.parametrize("changed", ["file", "batch"])
def test_child_manifest_must_preserve_parent_inventory_and_batches(tmp_path, changed):
    warehouse = setup_snapshot(tmp_path)
    append(warehouse, "batch-two", source(tmp_path, SECOND, "second.json"))
    value = manifest(warehouse, 2)
    if changed == "file":
        value["files"][0]["sha256"] = "0" * 64
    else:
        value["batches"][0]["content_sha256"] = "0" * 64
    rewrite_current_manifest(warehouse, value)
    before = fingerprints(warehouse)
    with pytest.raises(LakeError, match="append immutably"):
        verify(warehouse)
    assert fingerprints(warehouse) == before


def test_historical_query_reads_only_its_validated_selected_inventory(tmp_path):
    warehouse = setup_snapshot(tmp_path)
    expected = query(warehouse, snapshot=1)
    append(warehouse, "batch-two", source(tmp_path, SECOND, "second.json"))
    latest_only = next((warehouse / "data" / "batch-two").rglob("*.parquet"))
    latest_only.write_bytes(b"corrupt later snapshot file")
    unchanged = file_evidence(latest_only)
    assert query(warehouse, snapshot=1) == expected
    verify(warehouse, snapshot=1)
    with pytest.raises(LakeError):
        query(warehouse)
    with pytest.raises(LakeError):
        verify(warehouse)
    assert file_evidence(latest_only) == unchanged
