"""Append strict JSON batches to real Parquet snapshots and run fixed DuckDB reports."""

import argparse
import json
import sys

from . import LakeError, append, initialize, query, snapshots, verify


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init", "append", "history", "verify", "query"):
        command = commands.add_parser(name)
        command.add_argument("--warehouse", required=True)
        if name == "append":
            command.add_argument("--batch", required=True)
            command.add_argument("--source", required=True)
            command.add_argument("--fail-at", choices=("staged", "before_current"))
        if name in ("verify", "query"):
            command.add_argument("--snapshot", type=int)
        if name == "query":
            command.add_argument(
                "--report", choices=("summary", "daily", "category", "top"), default="summary"
            )
            command.add_argument("--limit", type=int, default=10)
    args = parser.parse_args(argv)
    try:
        if args.command == "init":
            result = initialize(args.warehouse)
        elif args.command == "append":
            result = append(args.warehouse, args.batch, args.source, args.fail_at)
        elif args.command == "history":
            result = snapshots(args.warehouse)
        elif args.command == "verify":
            result = verify(args.warehouse, args.snapshot)
        else:
            result = query(args.warehouse, args.report, args.snapshot, args.limit)
    except (LakeError, OSError) as exc:
        message = str(exc) if isinstance(exc, LakeError) else "owned filesystem operation failed"
        print(json.dumps({"error": message}), file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
