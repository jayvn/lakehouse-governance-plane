"""Topological DAG workflow orchestrator wiring Stream -> Governance -> Iceberg -> Lineage -> OTel -> Drift."""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from governance_plane.drift import DriftDetector
from governance_plane.lakehouse import IcebergLakehouse
from governance_plane.lineage import LineageTracker
from governance_plane.models import (
    DLQRecord,
    DriftReport,
    GovernancePolicy,
    PipelineRunReport,
    PurposeScope,
    TaskRunStatus,
)
from governance_plane.observability import TelemetryRuntime
from governance_plane.policy import GovernanceEngine
from governance_plane.stream import PartitionedEventLog


@dataclass
class DAGTask:
    name: str
    dependencies: tuple[str, ...]
    fn: Callable[[dict[str, Any]], dict[str, Any]]
    max_retries: int = 1


def topological_order(tasks: list[DAGTask]) -> list[DAGTask]:
    """Deterministically sort DAG tasks respecting dependencies (Kahn's algorithm)."""
    by_name = {t.name: t for t in tasks}
    indegree = {t.name: len(t.dependencies) for t in tasks}
    dependents: dict[str, list[str]] = {t.name: [] for t in tasks}
    for t in tasks:
        for dep in t.dependencies:
            if dep not in by_name:
                raise ValueError(f"Task '{t.name}' depends on unknown task '{dep}'")
            dependents[dep].append(t.name)

    ready = sorted(name for name, deg in indegree.items() if deg == 0)
    ordered: list[DAGTask] = []
    while ready:
        curr = ready.pop(0)
        ordered.append(by_name[curr])
        for nxt in dependents[curr]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                ready.append(nxt)
                ready.sort()
    if len(ordered) != len(tasks):
        raise ValueError("Cycle detected in pipeline DAG")
    return ordered


class GovernancePipelineOrchestrator:
    """Executes fail-closed, crash-safe governed streaming micro-batches with OTel & OpenLineage."""

    def __init__(
        self,
        root_dir: str | Path,
        policy: GovernancePolicy,
        num_partitions: int = 4,
        hmac_salt: str = "synthetic-demo-salt-v1",
    ) -> None:
        self.root = Path(root_dir)
        self.policy = policy
        self.stream = PartitionedEventLog(self.root / "stream", num_partitions=num_partitions)
        self.engine = GovernanceEngine(policy, hmac_salt=hmac_salt)
        self.lakehouse = IcebergLakehouse(self.root / "lakehouse")
        self.lineage = LineageTracker(self.root)
        self.telemetry = TelemetryRuntime(self.root)
        self.drift = DriftDetector(policy.drift_thresholds)
        self.retrain_log_path = self.root / "mlops" / "retrain_triggers.jsonl"
        self.retrain_log_path.parent.mkdir(parents=True, exist_ok=True)

    def _run_task(self, task: DAGTask, ctx: dict[str, Any]) -> TaskRunStatus:
        attempts = 0
        t0 = time.perf_counter()
        last_exc: Exception | None = None
        while attempts <= task.max_retries:
            attempts += 1
            try:
                with self.telemetry.span(
                    f"dag.task.{task.name}",
                    attributes={"dag.task": task.name, "dag.attempt": attempts},
                ):
                    meta = task.fn(ctx)
                dur_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                return TaskRunStatus(
                    task_name=task.name,
                    status="SUCCESS",
                    attempts=attempts,
                    duration_ms=dur_ms,
                    metadata=meta,
                )
            except Exception as exc:
                last_exc = exc
                if attempts > task.max_retries:
                    break
        dur_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        assert last_exc is not None
        raise RuntimeError(f"Task '{task.name}' failed after {attempts} attempt(s) ({dur_ms}ms): {last_exc}") from last_exc

    def run_microbatch(
        self,
        purpose: PurposeScope,
        consumer_group: str | None = None,
        max_records: int = 10000,
    ) -> tuple[PipelineRunReport, DriftReport]:
        """Run one end-to-end governed DAG execution for `purpose`."""
        run_id = f"run-{uuid.uuid4().hex[:12]}"
        group = consumer_group or f"gov-worker-{purpose.value}"
        job_name = f"governed_stream_to_iceberg_{purpose.value}"
        input_dataset = f"wal://telemetry.raw.v1/{group}"
        output_dataset = self.lakehouse.table_identifier(purpose)

        t_start = time.perf_counter()
        self.telemetry.reset_memory_counter()
        task_statuses: list[TaskRunStatus] = []
        lineage_count = 0

        ctx: dict[str, Any] = {
            "run_id": run_id,
            "purpose": purpose,
            "consumer_group": group,
            "baseline_snapshot_id": self.lakehouse.current_snapshot_id(purpose),
        }

        self.lineage.emit_start(
            run_id=run_id,
            job_name=job_name,
            input_dataset=input_dataset,
            policy_id=self.policy.policy_id,
            policy_sha256=self.engine.policy_hash,
            purpose=purpose.value,
        )
        lineage_count += 1

        def task_poll(c: dict[str, Any]) -> dict[str, Any]:
            batch = self.stream.poll_and_validate(
                consumer_group=group,
                max_records=max_records,
                allowed_lateness_seconds=self.policy.late_event_watermark_seconds,
            )
            c["poll"] = batch
            return {
                "raw_consumed": batch.raw_consumed,
                "valid": len(batch.valid_events),
                "duplicates": batch.duplicates_skipped,
                "late": len(batch.late_events),
                "malformed_dlq": len(batch.dlq_records),
            }

        def task_govern(c: dict[str, Any]) -> dict[str, Any]:
            poll = c["poll"]
            gov = self.engine.govern_batch(poll.valid_events, purpose=purpose, run_id=run_id)
            c["gov"] = gov
            if gov.rejected_events:
                now = datetime.now(UTC)
                dlq_items = [
                    DLQRecord(
                        dlq_id=f"gov-{run_id}-{idx}",
                        partition=-1,
                        offset=-1,
                        reason_code=rej.reason_code,
                        detail=rej.detail,
                        recorded_at=now,
                        event_id=rej.event_id,
                        tenant_id=rej.tenant_id,
                        payload_sha256=hashlib.sha256(
                            f"{rej.event_id}:{rej.reason_code}".encode()
                        ).hexdigest()[:16],
                    )
                    for idx, rej in enumerate(gov.rejected_events)
                ]
                self.stream.append_dlq(dlq_items)
            return {
                "governed": len(gov.governed_records),
                "rejected": len(gov.rejected_events),
                "pii_redactions": gov.total_pii_redactions,
                "min_k": gov.k_anon_min_observed,
            }

        def task_zero_leak_gate(c: dict[str, Any]) -> dict[str, Any]:
            gov = c["gov"]
            audit = self.engine.verify_zero_leak(gov.governed_records, purpose=purpose)
            c["audit"] = audit
            if not audit.passed:
                raise RuntimeError(
                    f"Fail-closed zero-leak governance breach ({len(audit.violations)} violations): "
                    + "; ".join(audit.violations[:3])
                )
            return {"passed": audit.passed, "records_scanned": audit.records_scanned, "min_k": audit.min_k_verified}

        def task_commit_iceberg(c: dict[str, Any]) -> dict[str, Any]:
            gov = c["gov"]
            snap_id = self.lakehouse.append_records(
                purpose=purpose,
                records=gov.governed_records,
                run_id=run_id,
                policy_id=self.policy.policy_id,
                policy_hash=self.engine.policy_hash,
            )
            c["new_snapshot_id"] = snap_id
            # Commit stream offsets, dedup state & watermarks ONLY AFTER Iceberg snapshot succeeds
            self.stream.commit_offsets(
                group,
                c["poll"].pending_offsets,
                committed_event_ids=c["poll"].pending_event_ids,
                watermarks=c["poll"].pending_watermarks,
            )
            return {"snapshot_id": snap_id, "rows_committed": len(gov.governed_records)}

        def task_drift(c: dict[str, Any]) -> dict[str, Any]:
            base_snap = c["baseline_snapshot_id"]
            new_snap = c["new_snapshot_id"]
            gov = c["gov"]
            current_rows = [r.model_dump() for r in gov.governed_records]
            if base_snap is not None:
                baseline_rows = self.lakehouse.read_records(purpose, snapshot_id=base_snap)
            else:
                baseline_rows = current_rows
            drift_rep = self.drift.evaluate(
                run_id=run_id,
                purpose=purpose,
                baseline_rows=baseline_rows,
                current_rows=current_rows,
                baseline_snapshot_id=base_snap,
                current_snapshot_id=new_snap,
            )
            c["drift"] = drift_rep
            if drift_rep.retrain_triggered:
                with self.retrain_log_path.open("a", encoding="utf-8") as fh:
                    fh.write(
                        json.dumps(
                            {
                                "triggered_at": datetime.now(UTC).isoformat(),
                                "run_id": run_id,
                                "purpose": purpose.value,
                                "snapshot_id": new_snap,
                                "reasons": drift_rep.trigger_reasons,
                            },
                            separators=(",", ":"),
                        )
                        + "\n"
                    )
            return {
                "overall_status": drift_rep.overall_status,
                "retrain_triggered": drift_rep.retrain_triggered,
                "anomaly_rate": drift_rep.anomaly_rate,
            }

        dag = topological_order(
            [
                DAGTask("poll_stream", (), task_poll, max_retries=1),
                DAGTask("govern_deidentify", ("poll_stream",), task_govern, max_retries=0),
                DAGTask("verify_zero_leak", ("govern_deidentify",), task_zero_leak_gate, max_retries=0),
                DAGTask("commit_iceberg_and_offsets", ("verify_zero_leak",), task_commit_iceberg, max_retries=1),
                DAGTask("evaluate_drift", ("commit_iceberg_and_offsets",), task_drift, max_retries=0),
            ]
        )

        try:
            with self.telemetry.span(
                "pipeline.microbatch",
                attributes={
                    "governance.run_id": run_id,
                    "governance.purpose": purpose.value,
                    "governance.policy_id": self.policy.policy_id,
                    "governance.policy_sha256": self.engine.policy_hash,
                },
            ):
                for task in dag:
                    task_statuses.append(self._run_task(task, ctx))
        except Exception as exc:
            self.lineage.emit_fail(run_id=run_id, job_name=job_name, error_message=str(exc))
            raise

        poll = ctx["poll"]
        gov = ctx["gov"]
        audit = ctx["audit"]
        drift_rep: DriftReport = ctx["drift"]
        new_snap = ctx["new_snapshot_id"]

        rej_counts: dict[str, int] = {}
        for rej in gov.rejected_events:
            rej_counts[rej.reason_code] = rej_counts.get(rej.reason_code, 0) + 1

        q_consent = (
            rej_counts.get("CONSENT_REVOKED_OR_EXPIRED", 0)
            + rej_counts.get("CONSENT_EXPIRED_AT_EVENT_TIME", 0)
            + rej_counts.get("PURPOSE_NOT_AUTHORIZED", 0)
        )
        q_k_anon = rej_counts.get("K_ANONYMITY_SUPPRESSED", 0)
        q_injection = rej_counts.get("ADVERSARIAL_INJECTION_BLOCKED", 0)
        q_malformed = len(poll.dlq_records)

        self.lineage.emit_complete(
            run_id=run_id,
            job_name=job_name,
            input_dataset=input_dataset,
            output_dataset=output_dataset,
            policy_id=self.policy.policy_id,
            policy_sha256=self.engine.policy_hash,
            purpose=purpose.value,
            iceberg_snapshot_id=new_snap,
            column_transforms=gov.column_transforms,
            records_committed=len(gov.governed_records),
            quarantined_total=q_consent + q_k_anon + q_injection + q_malformed,
            zero_leak_passed=audit.passed,
        )
        lineage_count += 1

        total_ms = round((time.perf_counter() - t_start) * 1000.0, 3)
        report = PipelineRunReport(
            run_id=run_id,
            purpose=purpose,
            policy_id=self.policy.policy_id,
            policy_sha256=self.engine.policy_hash,
            raw_consumed=poll.raw_consumed,
            duplicates_skipped=poll.duplicates_skipped,
            late_events_routed=len(poll.late_events),
            quarantined_consent=q_consent,
            quarantined_k_anon=q_k_anon,
            quarantined_malformed=q_malformed,
            quarantined_injection=q_injection,
            governed_committed=len(gov.governed_records),
            iceberg_snapshot_id=new_snap,
            zero_leak_passed=audit.passed,
            zero_leak_violations=len(audit.violations),
            drift_status=drift_rep.overall_status,
            retrain_triggered=drift_rep.retrain_triggered,
            otel_span_count=self.telemetry.span_count(),
            lineage_events_emitted=lineage_count,
            total_duration_ms=total_ms,
            tasks=task_statuses,
        )
        return report, drift_rep
