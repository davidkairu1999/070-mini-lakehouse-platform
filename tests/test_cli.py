"""Actual native-engine CLI persistence and controlled bounded failure exits."""

import json
import os
import subprocess
import sys
from pathlib import Path

from support import SECOND, file_evidence, fingerprints, source

from lakehouse import append, initialize
from lakehouse.__main__ import main


def cli(*arguments):
    return subprocess.run(
        [sys.executable, "-m", "lakehouse", *map(str, arguments)],
        cwd=Path(__file__).resolve().parents[1],
        text=True,
        capture_output=True,
        timeout=15,
        check=False,
    )


def test_actual_cli_restart_historical_query_and_staged_retry(tmp_path):
    warehouse = tmp_path / "warehouse"
    first, second = source(tmp_path), source(tmp_path, SECOND, "second.json")
    preserved = {path: file_evidence(path) for path in (first, second)}
    assert cli("init", "--warehouse", warehouse).returncode == 0
    committed = cli("append", "--warehouse", warehouse, "--batch", "first", "--source", first)
    assert committed.returncode == 0, committed.stderr
    assert json.loads(committed.stdout)["snapshot_id"] == 1
    before = fingerprints(warehouse)
    failed = cli(
        "append",
        "--warehouse",
        warehouse,
        "--batch",
        "second",
        "--source",
        second,
        "--fail-at",
        "staged",
    )
    assert failed.returncode == 2 and "Traceback" not in failed.stderr
    assert fingerprints(warehouse) == before
    retried = cli("append", "--warehouse", warehouse, "--batch", "second", "--source", second)
    assert retried.returncode == 0 and json.loads(retried.stdout)["snapshot_id"] == 2
    historical = cli("query", "--warehouse", warehouse, "--snapshot", "1")
    latest = cli("query", "--warehouse", warehouse)
    assert historical.returncode == latest.returncode == 0
    assert json.loads(historical.stdout)["rows"][0]["revenue_cents"] == 350
    assert json.loads(latest.stdout)["rows"][0]["revenue_cents"] == 1250
    replay = cli("append", "--warehouse", warehouse, "--batch", "first", "--source", first)
    assert replay.returncode == 0
    assert json.loads(replay.stdout) == {
        "status": "replay",
        "snapshot_id": 2,
        "batch_snapshot": 1,
        "row_count": 5,
    }
    history = cli("history", "--warehouse", warehouse)
    assert history.returncode == 0 and json.loads(history.stdout)["current"] == 2
    verified = cli("verify", "--warehouse", warehouse)
    assert verified.returncode == 0 and json.loads(verified.stdout)["row_count"] == 5
    assert {path: file_evidence(path) for path in preserved} == preserved


def test_actual_cli_pre_current_failure_preserves_unpublished_evidence(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    append(warehouse, "first", source(tmp_path))
    failed = cli(
        "append",
        "--warehouse",
        warehouse,
        "--batch",
        "second",
        "--source",
        source(tmp_path, SECOND, "second.json"),
        "--fail-at",
        "before_current",
    )
    assert failed.returncode == 2 and "Traceback" not in failed.stderr
    assert "unpublished" in json.loads(failed.stderr)["error"]
    before = fingerprints(warehouse)
    history = cli("history", "--warehouse", warehouse)
    report = json.loads(history.stdout)
    assert report["current"] == 1 and "snapshots/000002.json" in report["unpublished"]
    assert cli("verify", "--warehouse", warehouse).returncode == 2
    query = cli("query", "--warehouse", warehouse)
    assert query.returncode == 0 and json.loads(query.stdout)["rows"][0]["revenue_cents"] == 350
    assert fingerprints(warehouse) == before


def test_fifo_and_oversized_source_are_controlled_without_waiting_for_input(tmp_path):
    warehouse = tmp_path / "warehouse"
    initialize(warehouse)
    fifo = tmp_path / "fifo.json"
    os.mkfifo(fifo)
    huge = tmp_path / "huge.json"
    huge.write_bytes(b" " * 262145)
    before = fingerprints(warehouse)
    for selected in (fifo, huge):
        result = cli("append", "--warehouse", warehouse, "--batch", "invalid", "--source", selected)
        assert result.returncode == 2 and "Traceback" not in result.stderr
        assert json.loads(result.stderr)["error"]
        assert fingerprints(warehouse) == before


def test_cli_main_dispatch_and_controlled_error_json(tmp_path, capsys):
    warehouse = tmp_path / "warehouse"
    assert main(["init", "--warehouse", str(warehouse)]) == 0
    capsys.readouterr()
    path = source(tmp_path)
    assert (
        main(["append", "--warehouse", str(warehouse), "--batch", "first", "--source", str(path)])
        == 0
    )
    assert json.loads(capsys.readouterr().out)["snapshot_id"] == 1
    assert main(["history", "--warehouse", str(warehouse)]) == 0
    assert json.loads(capsys.readouterr().out)["current"] == 1
    assert main(["verify", "--warehouse", str(warehouse), "--snapshot", "1"]) == 0
    assert json.loads(capsys.readouterr().out)["row_count"] == 3
    assert main(["query", "--warehouse", str(warehouse), "--report", "top", "--limit", "1"]) == 0
    assert json.loads(capsys.readouterr().out)["rows"][0]["order_id"] == "o1"
    assert main(["query", "--warehouse", str(warehouse), "--snapshot", "2"]) == 2
    assert json.loads(capsys.readouterr().err)["error"]
