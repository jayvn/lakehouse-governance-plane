"""OpenLineage v2-compatible run & column-level lineage tracker for governed Iceberg commits."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

OPENLINEAGE_SCHEMA_URL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
PRODUCER_URI = "https://github.com/jayvn/lakehouse-governance-plane"


class LineageTracker:
    """Emits append-only OpenLineage JSONL run events with column-level governance provenance."""

    def __init__(self, root_dir: str | Path, namespace: str = "ch.alpine.governance") -> None:
        self.root = Path(root_dir)
        self.namespace = namespace
        self.lineage_dir = self.root / "lineage"
        self.events_path = self.lineage_dir / "openlineage.jsonl"
        self.lineage_dir.mkdir(parents=True, exist_ok=True)

    def _write_event(self, event: dict[str, Any]) -> dict[str, Any]:
        with self.events_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, separators=(",", ":")) + "\n")
        return event

    def emit_start(
        self,
        run_id: str,
        job_name: str,
        input_dataset: str,
        policy_id: str,
        policy_sha256: str,
        purpose: str,
    ) -> dict[str, Any]:
        ev = {
            "eventType": "START",
            "eventTime": datetime.now(UTC).isoformat(),
            "producer": PRODUCER_URI,
            "schemaURL": OPENLINEAGE_SCHEMA_URL,
            "run": {
                "runId": run_id,
                "facets": {
                    "governancePolicy": {
                        "policyId": policy_id,
                        "policySha256": policy_sha256,
                        "purposeScope": purpose,
                    }
                },
            },
            "job": {"namespace": self.namespace, "name": job_name},
            "inputs": [{"namespace": f"{self.namespace}.stream", "name": input_dataset}],
            "outputs": [],
        }
        return self._write_event(ev)

    def emit_complete(
        self,
        run_id: str,
        job_name: str,
        input_dataset: str,
        output_dataset: str,
        policy_id: str,
        policy_sha256: str,
        purpose: str,
        iceberg_snapshot_id: int | None,
        column_transforms: dict[str, tuple[str, str]],
        records_committed: int,
        quarantined_total: int,
        zero_leak_passed: bool,
    ) -> dict[str, Any]:
        col_fields: dict[str, Any] = {}
        for out_col, (in_col, transform_type) in column_transforms.items():
            col_fields[out_col] = {
                "inputFields": [
                    {
                        "namespace": f"{self.namespace}.stream",
                        "name": input_dataset,
                        "field": in_col,
                        "transformations": [
                            {
                                "type": "DIRECT" if transform_type == "KEEP" else "MASKING",
                                "subtype": transform_type,
                                "masking": transform_type != "KEEP",
                            }
                        ],
                    }
                ]
            }

        ev = {
            "eventType": "COMPLETE",
            "eventTime": datetime.now(UTC).isoformat(),
            "producer": PRODUCER_URI,
            "schemaURL": OPENLINEAGE_SCHEMA_URL,
            "run": {
                "runId": run_id,
                "facets": {
                    "governancePolicy": {
                        "policyId": policy_id,
                        "policySha256": policy_sha256,
                        "purposeScope": purpose,
                        "zeroLeakPassed": zero_leak_passed,
                    }
                },
            },
            "job": {"namespace": self.namespace, "name": job_name},
            "inputs": [{"namespace": f"{self.namespace}.stream", "name": input_dataset}],
            "outputs": [
                {
                    "namespace": f"{self.namespace}.iceberg",
                    "name": output_dataset,
                    "facets": {
                        "version": {"datasetVersion": str(iceberg_snapshot_id or "none")},
                        "outputStatistics": {
                            "rowCount": records_committed,
                            "quarantinedCount": quarantined_total,
                        },
                        "columnLineage": {"fields": col_fields},
                    },
                }
            ],
        }
        return self._write_event(ev)

    def emit_fail(self, run_id: str, job_name: str, error_message: str) -> dict[str, Any]:
        ev = {
            "eventType": "FAIL",
            "eventTime": datetime.now(UTC).isoformat(),
            "producer": PRODUCER_URI,
            "schemaURL": OPENLINEAGE_SCHEMA_URL,
            "run": {
                "runId": run_id,
                "facets": {"errorMessage": {"message": error_message[:300]}},
            },
            "job": {"namespace": self.namespace, "name": job_name},
            "inputs": [],
            "outputs": [],
        }
        return self._write_event(ev)

    def load_events(self) -> list[dict[str, Any]]:
        if not self.events_path.exists():
            return []
        return [
            json.loads(line)
            for line in self.events_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

    def trace_column_provenance(self, output_dataset: str, column_name: str) -> list[dict[str, Any]]:
        """Return end-to-end lineage records explaining how `output_dataset.column_name` was governed."""
        matches: list[dict[str, Any]] = []
        for ev in self.load_events():
            if ev.get("eventType") != "COMPLETE":
                continue
            pol = (ev.get("run", {}).get("facets", {}) or {}).get("governancePolicy", {})
            for out in ev.get("outputs", []):
                if out.get("name") != output_dataset:
                    continue
                facets = out.get("facets", {})
                col_meta = (facets.get("columnLineage", {}).get("fields", {}) or {}).get(column_name)
                if col_meta:
                    matches.append(
                        {
                            "run_id": ev["run"]["runId"],
                            "event_time": ev["eventTime"],
                            "snapshot_id": facets.get("version", {}).get("datasetVersion"),
                            "policy_id": pol.get("policyId"),
                            "policy_sha256": pol.get("policySha256"),
                            "zero_leak_passed": pol.get("zeroLeakPassed"),
                            "output_column": column_name,
                            "input_fields": col_meta["inputFields"],
                        }
                    )
        return matches
