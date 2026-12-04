"""Immutable batch publication, repeat safety and preserved interruption evidence."""

import fcntl
import json

import pytest
from support import FIRST, SECOND, file_evidence, fingerprints, order, source

from lakehouse import LakeError, append, core, initialize, query, snapshots, verify


def pointer(warehouse):
    return json.loads((warehouse / "CURRENT").read_text())


def test_normalized_batch_replay_creates_no_new_snapshot_or_file(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    path = source(tmp_path)
    append(warehouse, "batch-one", path)
    before = fingerprints(warehouse)
    data_before = {path: file_evidence(path) for path in (warehouse / "data").rglob("*.parquet")}
    normalized_equivalent = [
        {**row, "category": f" {row['category'].upper()} "} for row in reversed(FIRST)
    ]
    replay_source = source(tmp_path, normalized_equivalent, "reordered.json")
    source_before = file_evidence(replay_source)
    append(warehouse, "batch-one", replay_source)
    assert pointer(warehouse)["snapshot_id"] == 1
    assert fingerprints(warehouse) == before
    assert {path: file_evidence(path) for path in data_before} == data_before
    assert file_evidence(replay_source) == source_before


@pytest.mark.parametrize("fault", ["batch_conflict", "duplicate_order", "conflicting_order"])
def test_batch_identity_and_global_order_conflicts_publish_nothing(tmp_path, fault):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    append(warehouse, "batch-one", source(tmp_path))
    before = fingerprints(warehouse)
    if fault == "batch_conflict":
        batch, rows = "batch-one", [order("different")]
    elif fault == "duplicate_order":
        batch, rows = "batch-two", [FIRST[0]]
    else:
        batch, rows = "batch-two", [{**FIRST[0], "unit_cents": 999}]
    with pytest.raises(LakeError):
        append(warehouse, batch, source(tmp_path, rows, "conflict.json"))
    assert fingerprints(warehouse) == before


def test_staged_failure_cleans_owned_staging_and_allows_same_batch_retry(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    append(warehouse, "batch-one", source(tmp_path))
    second = source(tmp_path, SECOND, "second.json")
    before, source_before = fingerprints(warehouse), file_evidence(second)
    with pytest.raises(LakeError):
        append(warehouse, "batch-two", second, fail_at="staged")
    assert fingerprints(warehouse) == before
    assert list((warehouse / ".staging").iterdir()) == []
    assert not (warehouse / "data" / "batch-two").exists()
    assert pointer(warehouse)["snapshot_id"] == 1
    append(warehouse, "batch-two", second)
    assert pointer(warehouse)["snapshot_id"] == 2
    assert file_evidence(second) == source_before
    verify(warehouse)


def test_before_current_failure_preserves_orphans_and_committed_reads(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    append(warehouse, "batch-one", source(tmp_path))
    committed = pointer(warehouse)
    original_files = {path: file_evidence(path) for path in (warehouse / "data").rglob("*.parquet")}
    first_result = query(warehouse, snapshot=1)
    with pytest.raises(LakeError):
        append(
            warehouse,
            "batch-two",
            source(tmp_path, SECOND, "second.json"),
            fail_at="before_current",
        )
    assert pointer(warehouse) == committed
    assert (warehouse / "snapshots" / "000002.json").is_file()
    assert list((warehouse / "data" / "batch-two").rglob("*.parquet"))
    assert list((warehouse / ".staging").iterdir()) == []
    assert {path: file_evidence(path) for path in original_files} == original_files
    preserved = fingerprints(warehouse)
    assert query(warehouse, snapshot=1) == first_result
    assert query(warehouse) == first_result
    verify(warehouse, snapshot=1)
    snapshots(warehouse)
    for operation in (
        lambda: verify(warehouse),
        lambda: verify(warehouse, snapshot=2),
        lambda: query(warehouse, snapshot=2),
        lambda: append(warehouse, "batch-three", source(tmp_path, [order("o6")], "third.json")),
    ):
        with pytest.raises(LakeError):
            operation()
        assert fingerprints(warehouse) == preserved


def test_cooperating_writer_lock_rejects_another_append_without_changes(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    path = source(tmp_path)
    before = fingerprints(warehouse)
    with (warehouse / ".lock").open("rb") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            with pytest.raises(LakeError, match="busy|lock"):
                append(warehouse, "competing", path)
            with pytest.raises(LakeError, match="busy|lock"):
                verify(warehouse)
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)
    assert fingerprints(warehouse) == before


@pytest.mark.parametrize("fault", ["unexpected", True, 1])
def test_unknown_failure_point_is_rejected_before_publication(tmp_path, fault):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    before = fingerprints(warehouse)
    with pytest.raises(LakeError):
        append(warehouse, "invalid", source(tmp_path), fail_at=fault)
    assert fingerprints(warehouse) == before


def test_post_current_cleanup_error_reports_committed_snapshot_without_rollback(
    tmp_path, monkeypatch
):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    actual_temporary_directory = core.TemporaryDirectory
    retained = []

    class FailedCleanup:
        def __init__(self, *args, **kwargs):
            self.actual = actual_temporary_directory(*args, **kwargs)
            retained.append(self.actual)

        def __enter__(self):
            return self.actual.__enter__()

        def __exit__(self, *_exception):
            raise OSError("injected temporary-directory cleanup failure")

    monkeypatch.setattr(core, "TemporaryDirectory", FailedCleanup)
    try:
        with pytest.raises(LakeError, match="snapshot committed but cleanup failed"):
            append(warehouse, "committed", source(tmp_path))
        assert pointer(warehouse)["snapshot_id"] == 1
        assert query(warehouse)["rows"] == [{"orders": 3, "units": 6, "revenue_cents": 350}]
        assert verify(warehouse, snapshot=1)["row_count"] == 3
        assert snapshots(warehouse)["unpublished"]
        with pytest.raises(LakeError, match="unpublished|unexpected"):
            verify(warehouse)
    finally:
        for temporary in retained:
            temporary.cleanup()


def test_twentieth_batch_is_supported_and_next_append_preserves_all_snapshots(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    for index in range(20):
        append(
            warehouse,
            f"batch-{index}",
            source(tmp_path, [order(f"id-{index}")], f"input-{index}.json"),
        )
    assert pointer(warehouse)["snapshot_id"] == 20
    before = fingerprints(warehouse)
    with pytest.raises(LakeError, match="batch or total-row limit"):
        append(warehouse, "overflow", source(tmp_path, [order("overflow")], "overflow.json"))
    assert fingerprints(warehouse) == before
    assert len(snapshots(warehouse)["snapshots"]) == 21


def test_actual_ten_thousand_row_boundary_rejects_next_row_atomically(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    for batch in range(10):
        rows = [order(f"row-{batch}-{index}", quantity=1, unit_cents=1) for index in range(1000)]
        append(warehouse, f"batch-{batch}", source(tmp_path, rows, f"source-{batch}.json"))
    assert query(warehouse)["rows"] == [{"orders": 10000, "units": 10000, "revenue_cents": 10000}]
    before = fingerprints(warehouse)
    with pytest.raises(LakeError, match="batch or total-row limit"):
        append(warehouse, "one-too-many", source(tmp_path, [order("extra")], "extra.json"))
    assert fingerprints(warehouse) == before
    assert pointer(warehouse)["snapshot_id"] == 10
