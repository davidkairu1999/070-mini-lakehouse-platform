"""A small owned Parquet lakehouse with versioned immutable snapshots."""

from .core import append, initialize, query, snapshots, verify
from .model import LakeError

__all__ = ["LakeError", "append", "initialize", "query", "snapshots", "verify"]
