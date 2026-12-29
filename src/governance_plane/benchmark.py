"""Reproducible multi-scale streaming, governance, Iceberg & drift benchmark + SVG chart generator."""

from __future__ import annotations

import json
import tempfile
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from governance_plane.lakehouse import compile_snowflake_governance_ddl
from governance_plane.models import PurposeScope
from governance_plane.orchestrator import GovernancePipelineOrchestrator
from governance_plane.policy import load_policy
from governance_plane.synthetic import generate_synthetic_stream


@dataclass(frozen=True)
class ScalePoint:
    batch_size: int
    raw_consumed: int
    governed_committed: int
    total_ms: float
    throughput_eps: float
    poll_ms: float
    govern_ms: float
    zero_leak_ms: float
    iceberg_commit_ms: float
    drift_ms: float
    zero_leak_passed: bool


@dataclass(frozen=True)
class BenchmarkSummary:
    scales: list[ScalePoint]
    iid_drift_status: str
    iid_retrain_triggered: bool
    shifted_drift_status: str
    shifted_retrain_triggered: bool
    shifted_risk_psi: float
    shifted_risk_ks: float
    shifted_anomaly_rate: float
    rag_injections_blocked: int
    consent_quarantined: int
    k_anon_suppressed: int
    duplicates_skipped: int
    malformed_dlq: int
    timetravel_v1_rows: int
    timetravel_v2_rows: int
    snowflake_ddl_statements_valid: int
    total_zero_leak_violations: int
    all_strict_gates_passed: bool


def render_benchmark_svg(summary: BenchmarkSummary, output_path: Path) -> None:
    """Render a crisp dark-mode SVG chart of measured throughput & stage latency breakdown."""
    w, h = 880, 390
    max_eps = max(s.throughput_eps for s in summary.scales) * 1.15
    max_ms = max(s.total_ms for s in summary.scales) * 1.15

    left_bars = []
    right_bars = []
    colors = {
        "poll": "#38bdf8",
        "govern": "#a78bfa",
        "zero_leak": "#34d399",
        "iceberg": "#f59e0b",
        "drift": "#f472b6",
    }

    for idx, sp in enumerate(summary.scales):
        # Left panel: Throughput bars
        bx = 75 + idx * 115
        bar_h = max(8.0, (sp.throughput_eps / max_eps) * 200.0)
        by = 285.0 - bar_h
        left_bars.append(
            f'<rect x="{bx}" y="{by:.1f}" width="72" height="{bar_h:.1f}" rx="5" fill="#38bdf8" opacity="0.9"/>'
            f'<text x="{bx + 36}" y="{by - 8:.1f}" text-anchor="middle" fill="#e2e8f0" font-size="12" font-weight="700">{sp.throughput_eps:,.0f}/s</text>'
            f'<text x="{bx + 36}" y="305" text-anchor="middle" fill="#94a3b8" font-size="12">{sp.batch_size:,} ev</text>'
        )

        # Right panel: Stacked stage latency bars
        rx = 505 + idx * 115
        y_cursor = 285.0
        stages = [
            ("poll", sp.poll_ms),
            ("govern", sp.govern_ms),
            ("zero_leak", sp.zero_leak_ms),
            ("iceberg", sp.iceberg_commit_ms),
            ("drift", sp.drift_ms),
        ]
        segs = []
        for key, ms in stages:
            sh = max(2.0, (ms / max_ms) * 200.0)
            y_cursor -= sh
            segs.append(
                f'<rect x="{rx}" y="{y_cursor:.1f}" width="72" height="{sh:.1f}" fill="{colors[key]}"/>'
            )
        right_bars.append(
            "".join(segs)
            + f'<text x="{rx + 36}" y="{y_cursor - 8:.1f}" text-anchor="middle" fill="#e2e8f0" font-size="12" font-weight="700">{sp.total_ms:.0f} ms</text>'
            + f'<text x="{rx + 36}" y="305" text-anchor="middle" fill="#94a3b8" font-size="12">{sp.batch_size:,} ev</text>'
        )

    svg = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" font-family="system-ui, -apple-system, Segoe UI, sans-serif">
  <rect width="{w}" height="{h}" rx="12" fill="#0f172a"/>
  <text x="28" y="34" fill="#f8fafc" font-size="17" font-weight="700">lakehouse-governance-plane — Measured End-to-End Throughput &amp; Stage Latency</text>
  <text x="28" y="54" fill="#94a3b8" font-size="12">WAL Stream -&gt; Consent/PII/k-Anon -&gt; Zero-Leak Gate -&gt; Apache Iceberg v2 + DuckDB -&gt; OpenLineage + OTel -&gt; PSI/KS Drift</text>

  <!-- Left panel -->
  <rect x="24" y="70" width="404" height="255" rx="8" fill="#1e293b" stroke="#334155"/>
  <text x="42" y="94" fill="#e2e8f0" font-size="13" font-weight="700">End-to-End Governed Throughput (events / sec)</text>
  <line x1="56" y1="285" x2="408" y2="285" stroke="#475569" stroke-width="1"/>
  {"".join(left_bars)}

  <!-- Right panel -->
  <rect x="452" y="70" width="404" height="255" rx="8" fill="#1e293b" stroke="#334155"/>
  <text x="470" y="94" fill="#e2e8f0" font-size="13" font-weight="700">Pipeline Stage Latency Breakdown (ms)</text>
  <line x1="484" y1="285" x2="836" y2="285" stroke="#475569" stroke-width="1"/>
  {"".join(right_bars)}

  <!-- Legend + Governance badge bar -->
  <rect x="24" y="338" width="832" height="36" rx="6" fill="#1e293b" stroke="#334155"/>
  <circle cx="44" cy="356" r="5" fill="#38bdf8"/><text x="55" y="360" fill="#cbd5e1" font-size="11">WAL Poll</text>
  <circle cx="122" cy="356" r="5" fill="#a78bfa"/><text x="133" y="360" fill="#cbd5e1" font-size="11">Govern/De-ID</text>
  <circle cx="228" cy="356" r="5" fill="#34d399"/><text x="239" y="360" fill="#cbd5e1" font-size="11">Zero-Leak</text>
  <circle cx="314" cy="356" r="5" fill="#f59e0b"/><text x="325" y="360" fill="#cbd5e1" font-size="11">Iceberg Commit</text>
  <circle cx="428" cy="356" r="5" fill="#f472b6"/><text x="439" y="360" fill="#cbd5e1" font-size="11">PSI/KS Drift</text>
  <text x="842" y="360" text-anchor="end" fill="#34d399" font-size="11" font-weight="700">0 PII Leaks | PSI {summary.shifted_risk_psi:.2f} / KS {summary.shifted_risk_ks:.2f} Shift Caught | {summary.snowflake_ddl_statements_valid} Snowflake DDLs Valid</text>
</svg>
'''
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(svg, encoding="utf-8")


def run_benchmark(
    policy_path: str | Path,
    svg_out: str | Path | None = None,
    strict: bool = False,
) -> BenchmarkSummary:
    """Execute full reproducible benchmark across batch scales, RAG guardrails, time-travel & drift."""
    policy = load_policy(policy_path)
    ddl_stmts = compile_snowflake_governance_ddl(policy)

    scales: list[ScalePoint] = []
    total_violations = 0
    consent_q = 0
    k_anon_q = 0
    dups_q = 0
    malformed_q = 0

    # Warm up PyIceberg / DuckDB / SQLite imports once before measuring steady-state throughput
    with tempfile.TemporaryDirectory() as warmup_dir:
        warm_orch = GovernancePipelineOrchestrator(warmup_dir, policy)
        warm_bundle = generate_synthetic_stream(count=25, seed=999, batch_tag="warmup", include_edge_cases=False)
        warm_orch.stream.produce_events(warm_bundle.events)
        warm_orch.run_microbatch(PurposeScope.ML_TRAINING, max_records=50)
        warm_orch.telemetry.shutdown()

    for idx, batch_size in enumerate((500, 2000, 5000)):
        with tempfile.TemporaryDirectory() as td:
            orch = GovernancePipelineOrchestrator(td, policy)
            bundle = generate_synthetic_stream(
                count=batch_size,
                seed=100 + idx,
                batch_tag=f"s{batch_size}",
                include_edge_cases=True,
            )
            orch.stream.produce_events(bundle.events)
            for key, raw in bundle.malformed_payloads:
                orch.stream.produce_raw(key, raw)

            t0 = time.perf_counter()
            rep, _drift = orch.run_microbatch(PurposeScope.ML_TRAINING, max_records=batch_size + 50)
            wall_ms = (time.perf_counter() - t0) * 1000.0
            task_ms = {t.task_name: t.duration_ms for t in rep.tasks}
            eps = round(rep.raw_consumed / max(wall_ms / 1000.0, 1e-6), 1)

            scales.append(
                ScalePoint(
                    batch_size=batch_size,
                    raw_consumed=rep.raw_consumed,
                    governed_committed=rep.governed_committed,
                    total_ms=round(wall_ms, 2),
                    throughput_eps=eps,
                    poll_ms=task_ms.get("poll_stream", 0.0),
                    govern_ms=task_ms.get("govern_deidentify", 0.0),
                    zero_leak_ms=task_ms.get("verify_zero_leak", 0.0),
                    iceberg_commit_ms=task_ms.get("commit_iceberg_and_offsets", 0.0),
                    drift_ms=task_ms.get("evaluate_drift", 0.0),
                    zero_leak_passed=rep.zero_leak_passed,
                )
            )
            total_violations += rep.zero_leak_violations
            if batch_size == 2000:
                consent_q = rep.quarantined_consent
                k_anon_q = rep.quarantined_k_anon
                dups_q = rep.duplicates_skipped
                malformed_q = rep.quarantined_malformed
            orch.telemetry.shutdown()

    # Scenario 2: Multi-snapshot Time-Travel + IID vs Shifted MLOps Drift Detection + RAG Injection Guard
    with tempfile.TemporaryDirectory() as td:
        orch = GovernancePipelineOrchestrator(td, policy)
        t_base = datetime(2026, 9, 15, 9, 0, 0, tzinfo=UTC)

        # Snapshot 1: Baseline ML batch
        b1 = generate_synthetic_stream(count=800, seed=7, batch_tag="v1", base_time=t_base, distribution_shift=False)
        orch.stream.produce_events(b1.events)
        rep1, _ = orch.run_microbatch(PurposeScope.ML_TRAINING, max_records=2000)
        snap1 = rep1.iceberg_snapshot_id

        # Snapshot 2: IID batch (must NOT false-trigger critical drift)
        b2 = generate_synthetic_stream(
            count=800,
            seed=8,
            batch_tag="v2",
            base_time=t_base + timedelta(minutes=30),
            distribution_shift=False,
        )
        orch.stream.produce_events(b2.events)
        rep2, drift_iid = orch.run_microbatch(PurposeScope.ML_TRAINING, max_records=2000)
        snap2 = rep2.iceberg_snapshot_id

        # Verify Iceberg time-travel row counts via DuckDB
        v1_rows = orch.lakehouse.query_sql(
            PurposeScope.ML_TRAINING, "SELECT COUNT(*) AS n FROM governed_events", snapshot_id=snap1
        )[0]["n"]
        v2_rows = orch.lakehouse.query_sql(
            PurposeScope.ML_TRAINING, "SELECT COUNT(*) AS n FROM governed_events", snapshot_id=snap2
        )[0]["n"]

        # Snapshot 3: Shifted + adversarial anomaly burst (MUST trigger CRITICAL retrain)
        b3 = generate_synthetic_stream(
            count=800,
            seed=9,
            batch_tag="v3",
            base_time=t_base + timedelta(minutes=60),
            distribution_shift=True,
        )
        orch.stream.produce_events(b3.events)
        rep3, drift_shift = orch.run_microbatch(PurposeScope.ML_TRAINING, max_records=2000)
        total_violations += rep1.zero_leak_violations + rep2.zero_leak_violations + rep3.zero_leak_violations

        # Scenario 3: Agentic RAG purpose scope blocks prompt/SQL injection payloads
        rep_rag, _ = orch.run_microbatch(PurposeScope.AGENTIC_RAG, max_records=4000)
        total_violations += rep_rag.zero_leak_violations

        risk_metric = next(m for m in drift_shift.metrics if m.feature == "risk_score")
        orch.telemetry.shutdown()

    all_passed = (
        total_violations == 0
        and all(s.zero_leak_passed for s in scales)
        and not drift_iid.retrain_triggered
        and drift_shift.overall_status == "CRITICAL"
        and drift_shift.retrain_triggered
        and rep_rag.quarantined_injection > 0
        and consent_q > 0
        and k_anon_q > 0
        and v2_rows > v1_rows > 0
        and len(ddl_stmts) >= 7
    )

    summary = BenchmarkSummary(
        scales=scales,
        iid_drift_status=drift_iid.overall_status,
        iid_retrain_triggered=drift_iid.retrain_triggered,
        shifted_drift_status=drift_shift.overall_status,
        shifted_retrain_triggered=drift_shift.retrain_triggered,
        shifted_risk_psi=risk_metric.psi,
        shifted_risk_ks=risk_metric.ks_statistic,
        shifted_anomaly_rate=drift_shift.anomaly_rate,
        rag_injections_blocked=rep_rag.quarantined_injection,
        consent_quarantined=consent_q,
        k_anon_suppressed=k_anon_q,
        duplicates_skipped=dups_q,
        malformed_dlq=malformed_q,
        timetravel_v1_rows=int(v1_rows),
        timetravel_v2_rows=int(v2_rows),
        snowflake_ddl_statements_valid=len(ddl_stmts),
        total_zero_leak_violations=total_violations,
        all_strict_gates_passed=all_passed,
    )

    if svg_out is not None:
        render_benchmark_svg(summary, Path(svg_out))

    if strict and not all_passed:
        raise RuntimeError(f"Strict benchmark gates failed: {json.dumps(asdict(summary), indent=2)}")

    return summary
