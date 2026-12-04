"""Strict source rows and canonical, bounded warehouse metadata."""

import hashlib
import json
import os
import re
import stat
from datetime import UTC, datetime
from pathlib import Path

MAX_SOURCE = 262144
MAX_MANIFEST = 131072
MAX_PARQUET = 1048576
SCHEMA_SPEC = [
    {"name": "order_id", "type": "string", "nullable": False},
    {"name": "occurred_at", "type": "timestamp[us,UTC]", "nullable": False},
    {"name": "order_date", "type": "date32", "nullable": False},
    {"name": "category", "type": "string", "nullable": False},
    {"name": "quantity", "type": "int64", "nullable": False},
    {"name": "unit_cents", "type": "int64", "nullable": False},
    {"name": "revenue_cents", "type": "int64", "nullable": False},
]
INPUT_FIELDS = {"order_id", "occurred_at", "category", "quantity", "unit_cents"}


class LakeError(ValueError):
    """Controlled input, ownership, snapshot, integrity or publication failure."""


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


SCHEMA_HASH = digest(canonical(SCHEMA_SPEC))


def integer(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise LakeError("integer outside supported range")
    return value


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", value):
        raise LakeError("invalid stable identifier")
    return value


def sha(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value):
        raise LakeError("invalid SHA-256 fingerprint")
    return value


def exact(value, fields):
    if not isinstance(value, dict) or set(value) != set(fields):
        raise LakeError("metadata or row schema mismatch")


def physical(value):
    try:
        path = Path(os.path.abspath(value))
        if path != path.resolve() or path.is_symlink():
            raise LakeError("symbolic-link paths are forbidden")
        return path
    except (OSError, ValueError, TypeError, RuntimeError) as exc:
        raise LakeError("invalid physical path") from exc


def read_file(path, limit):
    path = physical(path)
    try:
        selected = path.stat()
        if not stat.S_ISREG(selected.st_mode) or selected.st_nlink != 1 or selected.st_size > limit:
            raise LakeError("expected a bounded single-link regular file")
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb") as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size > limit:
                raise LakeError("file changed before inspection")
            data = stream.read(limit + 1)
            after = os.fstat(stream.fileno())

        def identity(value):
            return value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns

        if (
            len(data) > limit
            or len({identity(selected), identity(before), identity(after), identity(path.stat())})
            != 1
        ):
            raise LakeError("file changed during bounded inspection")
        return data
    except OSError as exc:
        raise LakeError("owned or selected file cannot be read") from exc


def _pairs(values):
    result = {}
    for key, value in values:
        if key in result:
            raise LakeError("duplicate JSON key")
        result[key] = value
    return result


def _integer(value):
    if len(value) > 18:
        raise LakeError("JSON integer token exceeds bounds")
    return int(value)


def _reject_number(_value):
    raise LakeError("only finite JSON integers are accepted")


def decode(data, limit=MAX_MANIFEST):
    if not isinstance(data, bytes) or len(data) > limit:
        raise LakeError("JSON byte limit exceeded")
    try:
        return json.loads(
            data.decode("utf-8"),
            object_pairs_hook=_pairs,
            parse_int=_integer,
            parse_float=_reject_number,
            parse_constant=_reject_number,
        )
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise LakeError("invalid bounded JSON") from exc


def timestamp(value, generated=False):
    pattern = (
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z"
        if generated
        else r"20[0-9]{2}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"
    )
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise LakeError("timestamp must use canonical UTC format")
    try:
        return datetime.fromisoformat(value)
    except ValueError as exc:
        raise LakeError("invalid UTC calendar timestamp") from exc


def now():
    return datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def normalize_row(value):
    exact(value, INPUT_FIELDS)
    order_id = identifier(value["order_id"])
    date = timestamp(value["occurred_at"])
    if not isinstance(value["category"], str):
        raise LakeError("invalid category")
    category = " ".join(value["category"].lower().split())
    if not re.fullmatch(r"[a-z0-9][a-z0-9 &-]{0,31}", category):
        raise LakeError("invalid category")
    quantity = integer(value["quantity"], 1, 10000)
    price = integer(value["unit_cents"], 0, 100000000)
    return {
        "order_id": order_id,
        "occurred_at": value["occurred_at"],
        "order_date": date.date().isoformat(),
        "category": category,
        "quantity": quantity,
        "unit_cents": price,
        "revenue_cents": quantity * price,
    }


def source_rows(path):
    raw = read_file(path, MAX_SOURCE)
    values = decode(raw, MAX_SOURCE)
    if not isinstance(values, list) or not 1 <= len(values) <= 1000:
        raise LakeError("a batch requires 1 through 1000 rows")
    rows = sorted([normalize_row(value) for value in values], key=lambda row: row["order_id"])
    if len({row["order_id"] for row in rows}) != len(rows):
        raise LakeError("duplicate order identifier in batch")
    if len({row["order_date"] for row in rows}) > 8:
        raise LakeError("a batch supports at most 8 UTC dates")
    return rows, digest(canonical(rows)), digest(raw)


def manifest(value, warehouse_id):
    exact(
        value,
        (
            "format",
            "warehouse_id",
            "snapshot_id",
            "parent",
            "parent_sha256",
            "schema_sha256",
            "created_at",
            "row_count",
            "batches",
            "files",
        ),
    )
    if (
        value["format"] != "lakehouse-snapshot-1"
        or value["warehouse_id"] != warehouse_id
        or value["schema_sha256"] != SCHEMA_HASH
    ):
        raise LakeError("snapshot format, ownership or schema mismatch")
    snapshot = integer(value["snapshot_id"], 0, 20)
    if snapshot == 0:
        if value["parent"] is not None or value["parent_sha256"] is not None:
            raise LakeError("invalid genesis parent")
    elif value["parent"] != snapshot - 1 or type(value["parent"]) is not int:
        raise LakeError("invalid snapshot parent")
    else:
        sha(value["parent_sha256"])
    timestamp(value["created_at"], generated=True)
    integer(value["row_count"], 0, 10000)
    if not isinstance(value["batches"], list) or len(value["batches"]) != snapshot:
        raise LakeError("snapshot batch count mismatch")
    if not isinstance(value["files"], list) or len(value["files"]) > 160:
        raise LakeError("snapshot file count exceeds bound")
    files = {}
    for item in value["files"]:
        exact(item, ("path", "sha256", "byte_count", "row_count", "date"))
        if not isinstance(item["date"], str):
            raise LakeError("invalid partition date")
        timestamp(item["date"] + "T00:00:00Z")
        if (
            not isinstance(item["path"], str)
            or not re.fullmatch(
                r"data/[A-Za-z0-9_-]{1,64}/date=[0-9]{4}-[0-9]{2}-[0-9]{2}/part-000\.parquet",
                item["path"],
            )
            or f"date={item['date']}/" not in item["path"]
        ):
            raise LakeError("unsafe or inconsistent data inventory path")
        if item["path"] in files:
            raise LakeError("duplicate inventory path")
        files[item["path"]] = item
        sha(item["sha256"])
        integer(item["byte_count"], 8, MAX_PARQUET)
        integer(item["row_count"], 1, 1000)
    if list(files) != sorted(files):
        raise LakeError("inventory must have deterministic path order")
    batch_ids, assigned = set(), set()
    for batch in value["batches"]:
        exact(batch, ("batch_id", "content_sha256", "source_sha256", "row_count", "files"))
        batch_id = identifier(batch["batch_id"])
        if batch_id in batch_ids:
            raise LakeError("duplicate batch identifier")
        batch_ids.add(batch_id)
        sha(batch["content_sha256"])
        sha(batch["source_sha256"])
        integer(batch["row_count"], 1, 1000)
        if (
            not isinstance(batch["files"], list)
            or not 1 <= len(batch["files"]) <= 8
            or any(not isinstance(path, str) for path in batch["files"])
            or batch["files"] != sorted(set(batch["files"]))
        ):
            raise LakeError("invalid batch file inventory")
        if any(
            path not in files or not path.startswith(f"data/{batch_id}/") or path in assigned
            for path in batch["files"]
        ):
            raise LakeError("batch file ownership mismatch")
        assigned.update(batch["files"])
        if sum(files[path]["row_count"] for path in batch["files"]) != batch["row_count"]:
            raise LakeError("batch row count mismatch")
    if (
        assigned != set(files)
        or sum(item["row_count"] for item in files.values()) != value["row_count"]
        or sum(item["row_count"] for item in value["batches"]) != value["row_count"]
    ):
        raise LakeError("snapshot inventory or row totals mismatch")
    return value
