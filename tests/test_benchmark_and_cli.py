"""Tests for the gov-plane CLI subcommands and strict benchmark runner."""

from __future__ import annotations

import json
from pathlib import Path

from governance_plane.cli import main

POLICY_PATH = Path(__file__).resolve().parent.parent / "policies" / "governance.yaml"


def test_cli_end_to_end_init_run_query_lineage_ddl(tmp_path: Path, capsys) -> None:
    ws = tmp_path / "cli_ws"

    assert main(["--data-dir", str(ws), "--policy", str(POLICY_PATH), "init", "--count", "250"]) == 0
    capsys.readouterr()

    assert main(["--data-dir", str(ws), "--policy", str(POLICY_PATH), "run", "--max-records", "500"]) == 0
    run_out = json.loads(capsys.readouterr().out)
    assert run_out["pipeline_report"]["zero_leak_passed"] is True
    assert run_out["pipeline_report"]["governed_committed"] > 0

    assert (
        main(
            [
                "--data-dir",
                str(ws),
                "--policy",
                str(POLICY_PATH),
                "query",
                "SELECT COUNT(*) AS n, SUM(pii_redactions) AS redactions FROM governed_events",
            ]
        )
        == 0
    )
    query_out = json.loads(capsys.readouterr().out)
    assert query_out[0]["n"] == run_out["pipeline_report"]["governed_committed"]

    assert main(["--data-dir", str(ws), "--policy", str(POLICY_PATH), "lineage", "--column", "subject_token"]) == 0
    lin_out = json.loads(capsys.readouterr().out)
    assert len(lin_out) >= 1
    assert lin_out[0]["input_fields"][0]["field"] == "subject_id"

    assert main(["--policy", str(POLICY_PATH), "snowflake-ddl"]) == 0
    ddl_out = capsys.readouterr().out
    assert "CREATE OR REPLACE ICEBERG TABLE" in ddl_out


def test_cli_strict_benchmark_generates_svg(tmp_path: Path, capsys) -> None:
    svg_path = tmp_path / "bench.svg"
    assert main(["--policy", str(POLICY_PATH), "bench", "--strict", "--svg", str(svg_path)]) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["all_strict_gates_passed"] is True
    assert summary["total_zero_leak_violations"] == 0
    assert svg_path.exists()
    assert "<svg" in svg_path.read_text(encoding="utf-8")
