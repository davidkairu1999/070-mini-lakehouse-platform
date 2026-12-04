"""Complete bounded order validation before publishing warehouse changes."""

import pytest
from support import FIRST, file_evidence, fingerprints, order, source

from lakehouse import LakeError, append, initialize


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("order_id", ""),
        ("order_id", "../escape"),
        ("order_id", "é"),
        ("order_id", "x" * 65),
        ("occurred_at", "2025-02-29T00:00:00Z"),
        ("occurred_at", "2025-01-01T00:00:00+00:00"),
        ("occurred_at", "2025-01-01T00:00:00.000Z"),
        ("occurred_at", "1999-12-31T23:59:59Z"),
        ("occurred_at", "2100-01-01T00:00:00Z"),
        ("occurred_at", "2025-01-01T00:00:60Z"),
        ("occurred_at", None),
        ("category", ""),
        ("category", " "),
        ("category", "x" * 33),
        ("category", "é"),
        ("category", "\ud800"),
        ("quantity", True),
        ("quantity", 0),
        ("quantity", -1),
        ("quantity", "1"),
        ("quantity", 1.0),
        ("quantity", 10001),
        ("unit_cents", False),
        ("unit_cents", -1),
        ("unit_cents", "1"),
        ("unit_cents", 1.0),
        ("unit_cents", 100000001),
    ],
)
def test_invalid_order_fields_leave_warehouse_and_source_unchanged(tmp_path, field, value):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    path = source(tmp_path, [{**order(), field: value}])
    before, input_before = fingerprints(warehouse), file_evidence(path)
    with pytest.raises(LakeError):
        append(warehouse, "bad", path)
    assert fingerprints(warehouse) == before
    assert file_evidence(path) == input_before


@pytest.mark.parametrize("field", ["order_id", "occurred_at", "category", "quantity", "unit_cents"])
def test_all_order_fields_are_required(tmp_path, field):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    item = order()
    del item[field]
    with pytest.raises(LakeError):
        append(warehouse, "missing-field", source(tmp_path, [item]))


@pytest.mark.parametrize(
    "rows",
    [
        [],
        {},
        [None],
        [{**order(), "extra": "unexpected"}],
        [order(), order()],
        [order(), order(unit_cents=2)],
        [order(f"o{i}") for i in range(1001)],
    ],
)
def test_array_schema_duplicates_and_record_bound(tmp_path, rows):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    before = fingerprints(warehouse)
    with pytest.raises(LakeError):
        append(warehouse, "bad", source(tmp_path, rows))
    assert fingerprints(warehouse) == before


@pytest.mark.parametrize(
    "data",
    [
        b"{",
        b"\xff",
        b'[{"order_id":"a","order_id":"b"}]',
        b'[{"quantity":NaN}]',
        b'[{"quantity":Infinity}]',
        b'[{"quantity":1e999999999999999999}]',
        b'[{"quantity":' + b"9" * 5000 + b"}]",
    ],
)
def test_malformed_or_unbounded_json_is_controlled(tmp_path, data):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    path = tmp_path / "bad.json"
    path.write_bytes(data)
    before = fingerprints(warehouse)
    with pytest.raises(LakeError):
        append(warehouse, "bad", path)
    assert fingerprints(warehouse) == before


def test_source_paths_must_be_regular_existing_nonsymlink_files(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    before = fingerprints(warehouse)
    path = source(tmp_path)
    alias = tmp_path / "alias.json"
    alias.symlink_to(path)
    for selected in (alias, tmp_path / "missing.json", tmp_path, None):
        with pytest.raises(LakeError):
            append(warehouse, "invalid", selected)
        assert fingerprints(warehouse) == before


@pytest.mark.parametrize("batch_id", ["", "../batch", "space here", "x" * 65, True, None])
def test_batch_identifiers_cannot_redirect_publication(tmp_path, batch_id):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    before = fingerprints(warehouse)
    with pytest.raises(LakeError):
        append(warehouse, batch_id, source(tmp_path, FIRST))
    assert fingerprints(warehouse) == before


def test_nine_distinct_dates_exceed_single_batch_bound(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    rows = [order(f"d{index}", f"2025-01-{index + 1:02d}T00:00:00Z") for index in range(9)]
    before = fingerprints(warehouse)
    with pytest.raises(LakeError):
        append(warehouse, "nine-dates", source(tmp_path, rows))
    assert fingerprints(warehouse) == before
