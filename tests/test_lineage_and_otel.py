"""Tests for OpenLineage v2 column-level provenance & real OpenTelemetry span emission."""

from __future__ import annotations

import json
from pathlib import Path

from governance_plane.lineage import LineageTracker
from governance_plane.observability import TelemetryRuntime


def test_openlineage_lifecycle_and_column_provenance(tmp_path: Path) -> None:
    tracker = LineageTracker(tmp_path)

    tracker.emit_start(
        run_id="run-ol-1",
        job_name="governed_ingestion_ml_training",
        input_dataset="wal://telemetry.raw.v1/gov-worker-ml_training",
        policy_id="ch-eu-governed-lakehouse-v1",
        policy_sha256="deadbeef01234567",
        purpose="ml_training",
    )
    tracker.emit_complete(
        run_id="run-ol-1",
        job_name="governed_ingestion_ml_training",
        input_dataset="wal://telemetry.raw.v1/gov-worker-ml_training",
        output_dataset="governed.telemetry_ml_training",
        policy_id="ch-eu-governed-lakehouse-v1",
        policy_sha256="deadbeef01234567",
        purpose="ml_training",
        iceberg_snapshot_id=987654321,
        column_transforms={
            "subject_token": ("subject_id", "PSEUDONYMIZE"),
            "postal_prefix": ("postal_code", "GENERALIZE_PREFIX2"),
        },
        records_committed=420,
        quarantined_total=5,
        zero_leak_passed=True,
    )
    tracker.emit_fail(
        run_id="run-ol-2",
        job_name="governed_ingestion_ml_training",
        error_message="Zero-leak gate rejected commit",
    )

    events = tracker.load_events()
    assert [e["eventType"] for e in events] == ["START", "COMPLETE", "FAIL"]
    assert events[1]["outputs"][0]["facets"]["version"]["datasetVersion"] == "987654321"
    assert events[1]["outputs"][0]["facets"]["outputStatistics"]["rowCount"] == 420
    assert events[1]["run"]["facets"]["governancePolicy"]["zeroLeakPassed"] is True

    prov = tracker.trace_column_provenance("governed.telemetry_ml_training", "subject_token")
    assert len(prov) == 1
    assert prov[0]["input_fields"][0]["field"] == "subject_id"
    assert prov[0]["input_fields"][0]["transformations"][0]["subtype"] == "PSEUDONYMIZE"


def test_opentelemetry_runtime_exports_w3c_spans(tmp_path: Path) -> None:
    rt = TelemetryRuntime(tmp_path)
    with rt.span("parent.job", {"batch": 100}) as parent_sp, rt.span("child.stage", {"stage": "govern"}):
        parent_trace_id = f"{parent_sp.get_span_context().trace_id:032x}"
    rt.shutdown()

    assert rt.span_count() == 2
    assert len(parent_trace_id) == 32
    lines = [json.loads(line) for line in rt.spans_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(lines) == 2
    trace_ids = {s["trace_id"] for s in lines}
    assert trace_ids == {parent_trace_id}
    child = next(s for s in lines if s["name"] == "child.stage")
    parent = next(s for s in lines if s["name"] == "parent.job")
    assert child["parent_span_id"] == parent["span_id"]
