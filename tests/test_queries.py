"""Actual bounded DuckDB reports over exact snapshot inventories."""

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from support import SECOND, file_evidence, fingerprints, source

from lakehouse import LakeError, append, core, initialize, query, snapshots, verify


def populated(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    append(warehouse, "batch-one", source(tmp_path))
    append(warehouse, "batch-two", source(tmp_path, SECOND, "second.json"))
    return warehouse


def test_all_real_duckdb_reports_match_hand_calculated_values(tmp_path):
    warehouse = populated(tmp_path)
    before = fingerprints(warehouse)
    assert query(warehouse)["rows"] == [{"orders": 5, "units": 12, "revenue_cents": 1250}]
    assert query(warehouse, "daily")["rows"] == [
        {"order_date": "2025-01-01", "orders": 2, "units": 5, "revenue_cents": 350},
        {"order_date": "2025-01-02", "orders": 2, "units": 5, "revenue_cents": 500},
        {"order_date": "2025-01-03", "orders": 1, "units": 2, "revenue_cents": 400},
    ]
    assert query(warehouse, "category")["rows"] == [
        {"category": "books", "orders": 3, "units": 7, "revenue_cents": 700},
        {"category": "office", "orders": 2, "units": 5, "revenue_cents": 550},
    ]
    assert query(warehouse, "top", limit=2)["rows"] == [
        {"order_id": "o4", "order_date": "2025-01-02", "category": "books", "revenue_cents": 500},
        {"order_id": "o5", "order_date": "2025-01-03", "category": "office", "revenue_cents": 400},
    ]
    verified = verify(warehouse)
    assert verified["engines"] == {"pyarrow": "26.0.1", "duckdb": "2.0.1"}
    assert len(query(warehouse)["files"]) == 4
    assert fingerprints(warehouse) == before


def test_genesis_historical_and_latest_snapshots_remain_distinct(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    assert query(warehouse)["rows"] == [{"orders": 0, "units": 0, "revenue_cents": 0}]
    assert query(warehouse, "daily")["rows"] == []
    append(warehouse, "batch-one", source(tmp_path))
    first = query(warehouse, snapshot=1)
    historical = {path: file_evidence(path) for path in (warehouse / "snapshots").glob("*.json")}
    first_files = {path: file_evidence(path) for path in (warehouse / "data").rglob("*.parquet")}
    append(warehouse, "batch-two", source(tmp_path, SECOND, "second.json"))
    assert query(warehouse, snapshot=1) == first
    assert first["rows"] == [{"orders": 3, "units": 6, "revenue_cents": 350}]
    assert query(warehouse, snapshot=0)["rows"] == [{"orders": 0, "units": 0, "revenue_cents": 0}]
    assert query(warehouse)["snapshot_id"] == 2
    assert {path: file_evidence(path) for path in historical} == historical
    assert {path: file_evidence(path) for path in first_files} == first_files
    history = snapshots(warehouse)
    assert history["current"] == 2 and history["unpublished"] == []
    assert [(item["snapshot_id"], item["row_count"]) for item in history["snapshots"]] == [
        (0, 0),
        (1, 3),
        (2, 5),
    ]


def test_actual_reader_remains_pinned_while_writer_advances_current(tmp_path, monkeypatch):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    append(warehouse, "batch-one", source(tmp_path))
    selected, release = threading.Event(), threading.Event()
    select_snapshot = core.selected

    def paused_selection(chain, pointer, snapshot):
        result = select_snapshot(chain, pointer, snapshot)
        if threading.current_thread().name.startswith("pinned-reader"):
            assert result["snapshot_id"] == 1
            selected.set()
            assert release.wait(5), "writer did not finish within the reader test budget"
        return result

    monkeypatch.setattr(core, "selected", paused_selection)
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="pinned-reader") as pool:
        future = pool.submit(query, warehouse)
        try:
            assert selected.wait(5), "reader did not pin a snapshot"
            append(warehouse, "batch-two", source(tmp_path, SECOND, "second.json"))
        finally:
            release.set()
        result = future.result(timeout=10)
    assert result["snapshot_id"] == 1
    assert result["rows"] == [{"orders": 3, "units": 6, "revenue_cents": 350}]
    assert query(warehouse)["snapshot_id"] == 2
    assert query(warehouse)["rows"][0]["revenue_cents"] == 1250


def test_unknown_files_are_not_read_or_adopted_by_committed_queries(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    append(warehouse, "batch-one", source(tmp_path))
    expected = query(warehouse)
    (warehouse / "data" / "batch-one" / "unregistered.parquet").write_bytes(b"not a Parquet file")
    (warehouse / "snapshots" / "000019.json").write_bytes(b"not a JSON manifest")
    before = fingerprints(warehouse)
    assert query(warehouse) == expected
    history = snapshots(warehouse)
    assert history["current"] == 1
    assert "snapshots/000019.json" in history["unpublished"]
    assert "data/batch-one/unregistered.parquet" in history["unpublished"]
    assert [item["snapshot_id"] for item in history["snapshots"]] == [0, 1]
    with pytest.raises(LakeError, match="unpublished|unexpected"):
        verify(warehouse)
    with pytest.raises(LakeError):
        query(warehouse, snapshot=19)
    assert fingerprints(warehouse) == before


@pytest.mark.parametrize(
    "options",
    [
        {"report": "SELECT * FROM arbitrary"},
        {"report": None},
        {"limit": 0},
        {"limit": 101},
        {"limit": True},
        {"snapshot": True},
        {"snapshot": -1},
        {"snapshot": 21},
        {"snapshot": 1},
    ],
)
def test_only_predefined_bounded_reports_and_committed_snapshots_are_allowed(tmp_path, options):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    before = fingerprints(warehouse)
    with pytest.raises(LakeError):
        query(warehouse, **options)
    assert fingerprints(warehouse) == before
