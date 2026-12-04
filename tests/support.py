"""Explicit synthetic orders and file-preservation evidence."""

import hashlib
import json


def order(
    identifier="o1",
    occurred_at="2025-01-01T00:00:00Z",
    category="books",
    quantity=2,
    unit_cents=100,
):
    return {
        "order_id": identifier,
        "occurred_at": occurred_at,
        "category": category,
        "quantity": quantity,
        "unit_cents": unit_cents,
    }


FIRST = [
    order("o1", "2025-01-01T00:00:00Z", "books", 2, 100),
    order("o2", "2025-01-01T23:59:59Z", "office", 3, 50),
    order("o3", "2025-01-02T00:00:00Z", "books", 1, 0),
]
SECOND = [
    order("o4", "2025-01-02T12:00:00Z", "books", 4, 125),
    order("o5", "2025-01-03T00:00:00Z", "office", 2, 200),
]


def source(root, rows=None, name="input.json"):
    path = root / name
    path.write_text(json.dumps(FIRST if rows is None else rows), encoding="utf-8")
    return path


def fingerprints(root):
    return {
        str(path.relative_to(root)): (
            hashlib.sha256(path.read_bytes()).hexdigest(),
            path.stat().st_ino,
        )
        for path in root.rglob("*")
        if path.is_file()
    }


def file_evidence(path):
    return (
        hashlib.sha256(path.read_bytes()).hexdigest(),
        path.stat().st_ino,
        path.stat().st_mtime_ns,
    )
