"""Real installed Parquet/DuckDB publication, history and failure evidence."""

import hashlib
import json
import platform
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


def fingerprint(path):
    return hashlib.sha256(path.read_bytes()).hexdigest(), path.stat().st_mtime_ns


def main():
    root = Path(__file__).resolve().parents[1]
    scratch, evidence = root / ".scratch", root / "evidence"
    scratch.mkdir(exist_ok=True)
    evidence.mkdir(exist_ok=True)
    receipt = evidence / "integration.json"
    receipt.unlink(missing_ok=True)
    sources = [root / f"fixtures/batch-{number}.json" for number in (1, 2, 3)]
    original = {source.name: fingerprint(source) for source in sources}
    expected_first = {"orders": 3, "units": 7, "revenue_cents": 4100}
    expected_latest = {"orders": 6, "units": 13, "revenue_cents": 7950}
    print(
        f"Project 070 actual installed native-engine demo ({platform.system()}, "
        f"Python {platform.python_version()})"
    )
    print(f"PyArrow {pa.__version__}; DuckDB {duckdb.__version__}; owned synthetic data only.")
    with TemporaryDirectory(prefix="lake-demo-", dir=scratch) as temporary:
        directory = Path(temporary)
        warehouse = directory / "warehouse"

        def invoke(label, arguments, expected=0, show=True):
            process = subprocess.run(
                [sys.executable, "-I", "-m", "lakehouse", *arguments],
                cwd=directory,
                text=True,
                capture_output=True,
                timeout=30,
                check=False,
            )
            assert process.returncode == expected, process.stderr
            result = json.loads(process.stderr if expected else process.stdout)
            if show:
                shown = {name: value for name, value in result.items() if name != "arrow_schema"}
                print(f"\n$ {label}\n{json.dumps(shown, sort_keys=True)}")
            return result

        invoke("lakehouse init --warehouse <owned-temp>", ["init", "--warehouse", str(warehouse)])
        pair = ["--warehouse", str(warehouse)]
        empty = invoke("lakehouse query (genesis)", ["query", *pair])
        assert empty["snapshot_id"] == 0 and empty["rows"] == [
            {"orders": 0, "units": 0, "revenue_cents": 0}
        ]
        first_commit = invoke(
            "lakehouse append --batch batch-1",
            ["append", *pair, "--batch", "batch-1", "--source", str(sources[0])],
        )
        assert first_commit["snapshot_id"] == 1 and first_commit["row_count"] == 3
        first_proof = invoke(
            "lakehouse verify --snapshot 1", ["verify", *pair, "--snapshot", "1"], show=False
        )
        old_files = [warehouse / item["path"] for item in first_proof["files"]]
        old_files += [warehouse / "snapshots/000000.json", warehouse / "snapshots/000001.json"]
        preserved = {str(path.relative_to(warehouse)): fingerprint(path) for path in old_files}
        second_commit = invoke(
            "lakehouse append --batch batch-2",
            ["append", *pair, "--batch", "batch-2", "--source", str(sources[1])],
        )
        assert second_commit["snapshot_id"] == 2 and second_commit["row_count"] == 6
        assert {
            str(path.relative_to(warehouse)): fingerprint(path) for path in old_files
        } == preserved
        historical = invoke("lakehouse query --snapshot 1", ["query", *pair, "--snapshot", "1"])
        latest = invoke("lakehouse query (latest)", ["query", *pair])
        assert historical["rows"] == [expected_first] and latest["rows"] == [expected_latest]
        assert len(historical["files"]) == 2 and len(latest["files"]) == 4
        reports = {
            name: invoke(
                f"lakehouse query --report {name}",
                ["query", *pair, "--report", name, "--limit", "3"],
            )
            for name in ("daily", "category", "top")
        }
        assert reports["daily"]["rows"] == [
            {"order_date": "2026-01-01", "orders": 2, "units": 6, "revenue_cents": 2900},
            {"order_date": "2026-01-02", "orders": 2, "units": 3, "revenue_cents": 1450},
            {"order_date": "2026-01-03", "orders": 2, "units": 4, "revenue_cents": 3600},
        ]
        assert reports["category"]["rows"] == [
            {"category": "books", "orders": 3, "units": 6, "revenue_cents": 7200},
            {"category": "gift", "orders": 1, "units": 1, "revenue_cents": 0},
            {"category": "office", "orders": 2, "units": 6, "revenue_cents": 750},
        ]
        assert [row["order_id"] for row in reports["top"]["rows"]] == ["o5", "o1", "o3"]
        history = invoke("lakehouse history", ["history", *pair])
        assert history["current"] == 2 and not history["unpublished"]
        current_before = fingerprint(warehouse / "CURRENT")
        replay = invoke(
            "lakehouse append --batch batch-1 (exact replay)",
            ["append", *pair, "--batch", "batch-1", "--source", str(sources[0])],
        )
        assert replay["status"] == "replay" and replay["batch_snapshot"] == 1
        assert fingerprint(warehouse / "CURRENT") == current_before
        conflict = json.loads(sources[0].read_text())
        conflict[0]["quantity"] = 3
        conflict_path = directory / "conflict.json"
        conflict_path.write_text(json.dumps(conflict))
        invoke(
            "lakehouse append --batch batch-1 (conflict; exit 2)",
            ["append", *pair, "--batch", "batch-1", "--source", str(conflict_path)],
            2,
        )
        assert fingerprint(warehouse / "CURRENT") == current_before
        native = invoke("lakehouse verify (all committed files)", ["verify", *pair])
        assert native["file_count"] == 4 and native["row_count"] == 6
        parquet_proof = []
        for item in native["files"]:
            data = (warehouse / item["path"]).read_bytes()
            parquet = pq.ParquetFile(pa.BufferReader(data))
            assert data[:4] == data[-4:] == b"PAR1"
            assert hashlib.sha256(data).hexdigest() == item["sha256"]
            assert parquet.metadata.num_rows == item["row_count"]
            assert all(not field.nullable for field in parquet.schema_arrow)
            parquet_proof.append(
                {
                    "path": item["path"],
                    "sha256": item["sha256"],
                    "rows": parquet.metadata.num_rows,
                    "header": "PAR1",
                    "footer": "PAR1",
                    "arrow_schema": str(parquet.schema_arrow),
                }
            )
        # Corrupt only a separately owned copy; the primary warehouse is preserved.
        corrupted = directory / "corrupted-copy"
        shutil.copytree(warehouse, corrupted)
        later = next(item for item in native["files"] if item["path"].startswith("data/batch-2/"))
        damaged = corrupted / later["path"]
        payload = bytearray(damaged.read_bytes())
        payload[len(payload) // 2] ^= 1
        damaged.write_bytes(payload)
        corrupted_pair = ["--warehouse", str(corrupted)]
        invoke("lakehouse query (corrupted owned copy; exit 2)", ["query", *corrupted_pair], 2)
        invoke("lakehouse verify (corrupted owned copy; exit 2)", ["verify", *corrupted_pair], 2)
        old_after_corruption = invoke(
            "lakehouse query --snapshot 1 (later-file corruption excluded)",
            ["query", *corrupted_pair, "--snapshot", "1"],
        )
        assert old_after_corruption["rows"] == [expected_first]
        published_files = [warehouse / item["path"] for item in native["files"]]
        published_files += [warehouse / f"snapshots/{number:06}.json" for number in (0, 1, 2)]
        published_files += [warehouse / "CURRENT"]
        published_before = {
            str(path.relative_to(warehouse)): fingerprint(path) for path in published_files
        }
        third = ["append", *pair, "--batch", "batch-3", "--source", str(sources[2])]
        invoke("lakehouse append --fail-at staged (exit 2)", [*third, "--fail-at", "staged"], 2)
        assert {
            str(path.relative_to(warehouse)): fingerprint(path) for path in published_files
        } == published_before
        assert (
            invoke("lakehouse history (staged failure cleaned)", ["history", *pair], show=False)
            == history
        )
        invoke(
            "lakehouse append --fail-at before_current (exit 2)",
            [*third, "--fail-at", "before_current"],
            2,
        )
        assert {
            str(path.relative_to(warehouse)): fingerprint(path) for path in published_files
        } == published_before
        orphan_history = invoke(
            "lakehouse history (unpublished entries retained)", ["history", *pair]
        )
        assert orphan_history["current"] == 2
        assert orphan_history["unpublished"] == ["data/batch-3", "snapshots/000003.json"]
        invoke("lakehouse verify (unpublished state; exit 2)", ["verify", *pair], 2)
        invoke("lakehouse append (unpublished state blocks writers; exit 2)", third, 2)
        invoke(
            "lakehouse query --snapshot 3 (uncommitted; exit 2)",
            ["query", *pair, "--snapshot", "3"],
            2,
        )
        assert invoke("lakehouse query (CURRENT preserved)", ["query", *pair])["rows"] == [
            expected_latest
        ]
        selected = invoke(
            "lakehouse verify --snapshot 2 (committed inventory)",
            ["verify", *pair, "--snapshot", "2"],
            show=False,
        )
        assert selected["manifest_sha256"] == native["manifest_sha256"]
        assert {source.name: fingerprint(source) for source in sources} == original
    assert not Path(temporary).exists()
    proof = {
        "status": "PASS",
        "runtime_versions": {
            "python": platform.python_version(),
            "platform": platform.system(),
            "pyarrow": pa.__version__,
            "duckdb": duckdb.__version__,
        },
        "history": history,
        "historical_query": historical,
        "latest_query": latest,
        "reports": reports,
        "verified_inventory": native,
        "parquet_proof": parquet_proof,
        "duplicate_batch": replay,
        "conflict_rejected": True,
        "staged_failure_preserved": True,
        "pre_current_failure_preserved": True,
        "unpublished": orphan_history["unpublished"],
        "orphan_snapshot_rejected": True,
        "corruption_detected": True,
        "historical_after_later_corruption": old_after_corruption,
        "source_preserved": True,
        "source_sha256": {name: value[0] for name, value in original.items()},
        "cleanup": {
            "owned_warehouses_removed": not warehouse.exists() and not corrupted.exists(),
            "owned_scratch_removed": not Path(temporary).exists(),
        },
    }
    receipt.write_text(json.dumps(proof, sort_keys=True, indent=2) + "\n")
    print(
        "\nVERIFIED: genuine Parquet/PyArrow and DuckDB; snapshots 0/1/2; "
        "4 immutable date-partitioned files."
    )
    print(
        "VERIFIED: historical 3 orders / 4100 cents; latest 6 orders / 7950 cents; "
        "all four reports match hand calculations."
    )
    print(
        "VERIFIED: exact replay, conflicts and corruption detected; staged failure cleaned; "
        "pre-CURRENT orphans retained/refused."
    )
    print(
        "VERIFIED: prior snapshots and source bytes/mtimes preserved; owned warehouses removed; "
        "integration.json records native evidence."
    )


if __name__ == "__main__":
    main()
