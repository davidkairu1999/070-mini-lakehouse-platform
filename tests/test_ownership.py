"""Warehouse initialization and physical ownership boundaries."""

import pytest
from support import fingerprints

from lakehouse import LakeError, initialize, snapshots, verify


def test_initialization_never_adopts_existing_or_unrelated_directory(tmp_path):
    warehouse = tmp_path / "unrelated"
    warehouse.mkdir()
    (warehouse / "preserve.txt").write_text("synthetic unrelated contents")
    before = fingerprints(warehouse)
    with pytest.raises(LakeError):
        initialize(warehouse)
    assert fingerprints(warehouse) == before
    with pytest.raises(LakeError):
        initialize(tmp_path / "missing-parent" / "warehouse")
    with pytest.raises(LakeError):
        initialize(None)


def test_initialization_creates_explicit_owned_layout_and_refuses_reinitialization(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    for name in ("WAREHOUSE.json", "CURRENT", ".lock"):
        assert (warehouse / name).is_file()
    for name in ("data", "snapshots", ".staging"):
        assert (warehouse / name).is_dir()
    before = fingerprints(warehouse)
    verify(warehouse)
    snapshots(warehouse)
    assert fingerprints(warehouse) == before
    with pytest.raises(LakeError):
        initialize(warehouse)
    assert fingerprints(warehouse) == before


@pytest.mark.parametrize(
    "fault",
    ["marker", "pointer", "missing_marker", "warehouse_symlink", "data_symlink", "staging_symlink"],
)
def test_invalid_ownership_pointer_or_directory_alias_fails_without_mutation(tmp_path, fault):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    selected = warehouse
    if fault == "marker":
        (warehouse / "WAREHOUSE.json").write_text("{}")
    elif fault == "pointer":
        (warehouse / "CURRENT").write_text("malformed pointer")
    elif fault == "missing_marker":
        (warehouse / "WAREHOUSE.json").unlink()
    elif fault == "warehouse_symlink":
        selected = tmp_path / "alias"
        selected.symlink_to(warehouse, target_is_directory=True)
    else:
        directory = "data" if fault == "data_symlink" else ".staging"
        moved = tmp_path / "moved"
        (warehouse / directory).rename(moved)
        (warehouse / directory).symlink_to(moved, target_is_directory=True)
    before = fingerprints(warehouse)
    with pytest.raises(LakeError):
        verify(selected)
    assert fingerprints(warehouse) == before


def test_missing_warehouse_read_never_initializes_it(tmp_path):
    warehouse = tmp_path / "missing"
    with pytest.raises(LakeError):
        verify(warehouse)
    assert not warehouse.exists()
