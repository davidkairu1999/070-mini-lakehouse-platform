"""Owned layout, a stable cooperating lock and pinned committed manifest chains."""

import fcntl
import os
import stat
import uuid
from contextlib import contextmanager

from .model import (
    MAX_MANIFEST,
    SCHEMA_HASH,
    LakeError,
    canonical,
    decode,
    digest,
    exact,
    integer,
    manifest,
    now,
    physical,
    read_file,
    sha,
)


def write_new(path, data):
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def initialize(warehouse):
    root = physical(warehouse)
    if root.exists() or not root.parent.is_dir():
        raise LakeError("warehouse must be a new directory under an existing parent")
    try:
        root.mkdir(mode=0o700)
        for name in ("data", "snapshots", ".staging"):
            (root / name).mkdir(mode=0o700)
        (root / ".lock").touch(mode=0o600, exist_ok=False)
        owner = {
            "format": "project100-lakehouse",
            "format_version": 1,
            "warehouse_id": uuid.uuid4().hex,
            "schema_sha256": SCHEMA_HASH,
        }
        write_new(root / "WAREHOUSE.json", canonical(owner))
        genesis = {
            "format": "lakehouse-snapshot-1",
            "warehouse_id": owner["warehouse_id"],
            "snapshot_id": 0,
            "parent": None,
            "parent_sha256": None,
            "schema_sha256": SCHEMA_HASH,
            "created_at": now(),
            "row_count": 0,
            "batches": [],
            "files": [],
        }
        data = canonical(manifest(genesis, owner["warehouse_id"]))
        write_new(root / "snapshots/000000.json", data)
        write_new(root / "CURRENT", canonical({"snapshot_id": 0, "manifest_sha256": digest(data)}))
        return {"initialized": True, "format_version": 1, "snapshot_id": 0}
    except OSError as exc:
        raise LakeError("initialization failed; inspect the newly owned directory") from exc


def owned(warehouse):
    root = physical(warehouse)
    try:
        if not root.is_dir():
            raise LakeError("owned warehouse is missing")
        owner = decode(read_file(root / "WAREHOUSE.json", 512), 512)
        exact(owner, ("format", "format_version", "warehouse_id", "schema_sha256"))
        if (
            owner["format"] != "project100-lakehouse"
            or type(owner["format_version"]) is not int
            or owner["format_version"] != 1
            or owner["schema_sha256"] != SCHEMA_HASH
            or uuid.UUID(hex=owner["warehouse_id"]).hex != owner["warehouse_id"]
        ):
            raise LakeError("warehouse format or ownership mismatch")
        for name in ("data", "snapshots", ".staging"):
            if not physical(root / name).is_dir():
                raise LakeError("owned warehouse directory is missing")
        if read_file(root / ".lock", 0) != b"":
            raise LakeError("invalid persistent lock")
        return root, owner
    except (OSError, ValueError, TypeError, AttributeError) as exc:
        raise LakeError("invalid owned warehouse") from exc


@contextmanager
def lock(warehouse, exclusive):
    root, _owner = owned(warehouse)
    body_started = False
    try:
        descriptor = os.open(root / ".lock", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb") as stream:
            selected = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(selected.st_mode)
                or selected.st_nlink != 1
                or selected.st_size != 0
            ):
                raise LakeError("invalid persistent lock file")
            try:
                fcntl.flock(stream, (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise LakeError("warehouse is busy with a cooperating writer or verifier") from exc
            try:
                current = (root / ".lock").stat()
                if (
                    (selected.st_dev, selected.st_ino) != (current.st_dev, current.st_ino)
                    or current.st_nlink != 1
                    or current.st_size != 0
                ):
                    raise LakeError("persistent lock identity changed")
                body_started = True
                yield root
            finally:
                fcntl.flock(stream, fcntl.LOCK_UN)
    except OSError as exc:
        if body_started:
            # Preserve publication/cleanup errors for the committed-state diagnostic.
            raise
        raise LakeError("cooperating warehouse lock failed") from exc


def load_chain(warehouse):
    root, owner = owned(warehouse)
    pointer_bytes = read_file(root / "CURRENT", 1024)
    pointer = decode(pointer_bytes, 1024)
    exact(pointer, ("snapshot_id", "manifest_sha256"))
    head = integer(pointer["snapshot_id"], 0, 20)
    expected_hash = sha(pointer["manifest_sha256"])
    chain, hashes = {}, {}
    for number in range(head, -1, -1):
        raw = read_file(root / f"snapshots/{number:06}.json", MAX_MANIFEST)
        if digest(raw) != expected_hash:
            raise LakeError("committed manifest fingerprint mismatch")
        value = manifest(decode(raw), owner["warehouse_id"])
        if value["snapshot_id"] != number or canonical(value) != raw:
            raise LakeError("snapshot number or canonical encoding mismatch")
        chain[number], hashes[number] = value, expected_hash
        expected_hash = value["parent_sha256"]
    for number in range(1, head + 1):
        previous, current = chain[number - 1], chain[number]
        old_files = {item["path"]: item for item in previous["files"]}
        new_files = {item["path"]: item for item in current["files"]}
        if (
            current["batches"][:-1] != previous["batches"]
            or any(new_files.get(path) != value for path, value in old_files.items())
            or set(new_files) - set(old_files) != set(current["batches"][-1]["files"])
        ):
            raise LakeError("snapshot does not append immutably to its parent")
    return root, pointer, pointer_bytes, chain, hashes


def selected(chain, pointer, snapshot):
    number = pointer["snapshot_id"] if snapshot is None else integer(snapshot, 0, 20)
    if number not in chain:
        raise LakeError("snapshot is not in the committed CURRENT ancestry")
    return chain[number]


def _entries(path, maximum):
    result = []
    with os.scandir(path) as iterator:
        for entry in iterator:
            if len(result) >= maximum:
                raise LakeError("warehouse directory entry limit exceeded")
            result.append(entry)
    return result


def unpublished(root, head):
    """Inspect bounded names only; never read or adopt an uncommitted manifest/file."""
    unknown = []
    allowed_root = {"WAREHOUSE.json", "CURRENT", ".lock", "data", "snapshots", ".staging"}
    unknown += [entry.name for entry in _entries(root, 32) if entry.name not in allowed_root]
    expected_snapshots = {f"{number:06}.json" for number in range(head["snapshot_id"] + 1)}
    unknown += [
        f"snapshots/{entry.name}"
        for entry in _entries(root / "snapshots", 64)
        if entry.name not in expected_snapshots
    ]
    unknown += [f".staging/{entry.name}" for entry in _entries(root / ".staging", 32)]
    files = {item["path"] for item in head["files"]}
    directories = {"data"}
    for path in files:
        parts = path.split("/")
        directories.update("/".join(parts[:count]) for count in (2, 3))
    frontier, count = ["data"], 0
    while frontier:
        relative = frontier.pop()
        for entry in _entries(root / relative, 192):
            count += 1
            if count > 512:
                raise LakeError("warehouse inventory entry limit exceeded")
            child = f"{relative}/{entry.name}"
            if child in directories and entry.is_dir(follow_symlinks=False):
                frontier.append(child)
            elif child not in files or not entry.is_file(follow_symlinks=False):
                unknown.append(child)
    return sorted(unknown)


def refuse_unpublished(root, head):
    if unpublished(root, head):
        raise LakeError("unpublished or unexpected warehouse entries require manual inspection")
