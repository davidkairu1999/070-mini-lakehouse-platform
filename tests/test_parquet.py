"""Genuine PyArrow Parquet files, fixed logical types and deterministic partitions."""

import pyarrow as pa
import pyarrow.parquet as pq
from support import FIRST, file_evidence, order, source

from lakehouse import append, initialize, verify

EXPECTED_SCHEMA = pa.schema(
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


def read_native(path):
    reader = pq.ParquetFile(path)
    try:
        assert reader.schema_arrow.equals(EXPECTED_SCHEMA)
        return reader.read().to_pylist()
    finally:
        reader.close()


def test_actual_parquet_schema_partition_inventory_and_exact_rows(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    input_path = source(tmp_path)
    before = file_evidence(input_path)
    append(warehouse, "batch-one", input_path)
    paths = sorted((warehouse / "data").rglob("*.parquet"))
    assert [str(path.relative_to(warehouse)) for path in paths] == [
        "data/batch-one/date=2025-01-01/part-000.parquet",
        "data/batch-one/date=2025-01-02/part-000.parquet",
    ]
    observed = []
    for path in paths:
        assert path.read_bytes()[:4] == path.read_bytes()[-4:] == b"PAR1"
        rows = read_native(path)
        assert all(f"date={row['order_date'].isoformat()}" == path.parent.name for row in rows)
        for row in rows:
            row["occurred_at"] = row["occurred_at"].strftime("%Y-%m-%dT%H:%M:%SZ")
            row["order_date"] = row["order_date"].isoformat()
        observed.extend(rows)
    expected = [
        {
            **row,
            "order_date": row["occurred_at"][:10],
            "revenue_cents": row["quantity"] * row["unit_cents"],
        }
        for row in FIRST
    ]
    assert sorted(observed, key=lambda row: row["order_id"]) == expected
    verify(warehouse)
    assert file_evidence(input_path) == before


def test_eight_date_partitions_and_maximum_integer_revenue_are_real_native_values(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    rows = [
        order(
            f"d{index}", f"2025-01-{index + 1:02d}T00:00:00Z", quantity=10000, unit_cents=100000000
        )
        for index in range(8)
    ]
    append(warehouse, "eight-dates", source(tmp_path, rows))
    paths = sorted((warehouse / "data").rglob("*.parquet"))
    assert len(paths) == 8
    assert all(read_native(path)[0]["revenue_cents"] == 1000000000000 for path in paths)
    verify(warehouse)
