"""Tests for MLOps PSI/KS drift detection, topological DAG orchestration & fail-closed aborts."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pytest

from governance_plane.drift import DriftDetector, compute_ks_2samp, compute_psi
from governance_plane.models import DriftThresholds, PurposeScope
from governance_plane.orchestrator import DAGTask, GovernancePipelineOrchestrator, topological_order
from governance_plane.policy import ZeroLeakAuditResult, load_policy
from governance_plane.synthetic import generate_synthetic_stream

POLICY_PATH = Path(__file__).resolve().parent.parent / "policies" / "governance.yaml"


def test_psi_and_ks_math_distinguish_iid_vs_shifted() -> None:
    rng = np.random.default_rng(42)
    base = rng.beta(2.0, 6.0, size=1000)
    iid = rng.beta(2.0, 6.0, size=1000)
    shifted = rng.beta(6.0, 2.0, size=1000)

    assert compute_psi(base, iid) < 0.08
    assert compute_ks_2samp(base, iid) < 0.10

    assert compute_psi(base, shifted) > 1.0
    assert compute_ks_2samp(base, shifted) > 0.50


def test_dag_topological_sort_and_cycle_detection() -> None:
    noop = lambda _ctx: {}  # noqa: E731
    tasks = [
        DAGTask("c", ("b",), noop),
        DAGTask("a", (), noop),
        DAGTask("b", ("a",), noop),
    ]
    assert [t.name for t in topological_order(tasks)] == ["a", "b", "c"]

    cyclic = [DAGTask("x", ("y",), noop), DAGTask("y", ("x",), noop)]
    with pytest.raises(ValueError, match="Cycle"):
        topological_order(cyclic)


def test_end_to_end_orchestrator_drift_retrain_and_fail_closed_gate(tmp_path: Path) -> None:
    policy = load_policy(POLICY_PATH)
    orch = GovernancePipelineOrchestrator(tmp_path / "ws", policy)
    t0 = datetime(2026, 9, 15, 9, 0, 0, tzinfo=UTC)

    # Batch 1: Baseline
    b1 = generate_synthetic_stream(count=400, seed=11, batch_tag="b1", base_time=t0, distribution_shift=False)
    orch.stream.produce_events(b1.events)
    rep1, drift1 = orch.run_microbatch(PurposeScope.ML_TRAINING, max_records=1000)
    assert rep1.zero_leak_passed
    assert rep1.governed_committed > 0
    assert rep1.iceberg_snapshot_id is not None
    assert not drift1.retrain_triggered

    # Batch 2: Distribution-shifted + anomaly burst -> CRITICAL retrain trigger
    b2 = generate_synthetic_stream(
        count=400, seed=12, batch_tag="b2", base_time=t0 + timedelta(minutes=30), distribution_shift=True
    )
    orch.stream.produce_events(b2.events)
    rep2, drift2 = orch.run_microbatch(PurposeScope.ML_TRAINING, max_records=1000)
    assert rep2.zero_leak_passed
    assert drift2.overall_status == "CRITICAL"
    assert drift2.retrain_triggered

    assert orch.retrain_log_path.exists()
    triggers = [
        json.loads(line) for line in orch.retrain_log_path.read_text(encoding="utf-8").splitlines() if line.strip()
    ]
    assert len(triggers) == 1
    assert triggers[0]["snapshot_id"] == rep2.iceberg_snapshot_id

    # Batch 3: Simulate zero-leak gate failure -> MUST abort commit, NOT advance offsets, emit OpenLineage FAIL
    group = f"gov-worker-{PurposeScope.ML_TRAINING.value}"
    offsets_before = orch.stream.load_offsets(group)
    snap_before = orch.lakehouse.current_snapshot_id(PurposeScope.ML_TRAINING)

    b3 = generate_synthetic_stream(
        count=100,
        seed=13,
        batch_tag="b3",
        base_time=t0 + timedelta(minutes=60),
        distribution_shift=False,
        include_edge_cases=False,
    )
    orch.stream.produce_events(b3.events)

    fake_fail = ZeroLeakAuditResult(
        passed=False,
        records_scanned=10,
        violations=["synthetic_forced_leak"],
        min_k_verified=0,
    )
    with (
        patch.object(orch.engine, "verify_zero_leak", return_value=fake_fail),
        pytest.raises(RuntimeError, match="Fail-closed zero-leak governance breach"),
    ):
        orch.run_microbatch(PurposeScope.ML_TRAINING, max_records=200)

    offsets_after = orch.stream.load_offsets(group)
    snap_after = orch.lakehouse.current_snapshot_id(PurposeScope.ML_TRAINING)
    assert offsets_after == offsets_before
    assert snap_after == snap_before

    ol_events = orch.lineage.load_events()
    assert ol_events[-1]["eventType"] == "FAIL"

    # Recovering after the abort replays Batch 3 cleanly (no events lost or falsely deduped)
    rep3, _drift3 = orch.run_microbatch(PurposeScope.ML_TRAINING, max_records=200)
    assert rep3.zero_leak_passed
    assert rep3.governed_committed > 0
    assert rep3.duplicates_skipped == 0
    orch.telemetry.shutdown()


def test_drift_detector_handles_empty_baseline() -> None:
    detector = DriftDetector(DriftThresholds())
    rep = detector.evaluate(run_id="r0", purpose=PurposeScope.ML_TRAINING, baseline_rows=[], current_rows=[])
    assert rep.overall_status == "OK"
    assert not rep.retrain_triggered
