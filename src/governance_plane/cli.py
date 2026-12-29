"""Command-line interface for lakehouse-governance-plane."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path

from governance_plane.benchmark import run_benchmark
from governance_plane.lakehouse import IcebergLakehouse, compile_snowflake_governance_ddl
from governance_plane.lineage import LineageTracker
from governance_plane.models import PurposeScope
from governance_plane.orchestrator import GovernancePipelineOrchestrator
from governance_plane.policy import load_policy
from governance_plane.synthetic import generate_synthetic_stream

DEFAULT_DATA_DIR = Path(".gov_plane_data")
DEFAULT_POLICY = Path("policies/governance.yaml")


def _default_policy_path() -> Path:
    if DEFAULT_POLICY.exists():
        return DEFAULT_POLICY
    pkg_root = Path(__file__).resolve().parents[2]
    candidate = pkg_root / "policies" / "governance.yaml"
    return candidate if candidate.exists() else DEFAULT_POLICY


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="gov-plane",
        description="Cloud-native streaming data governance, Apache Iceberg lakehouse & MLOps control plane",
    )
    p.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    p.add_argument("--policy", type=Path, default=_default_policy_path())
    sub = p.add_subparsers(dest="cmd", required=True)

    s_init = sub.add_parser("init", help="Produce a synthetic Swiss multi-domain event batch into the WAL")
    s_init.add_argument("--count", type=int, default=600)
    s_init.add_argument("--seed", type=int, default=42)
    s_init.add_argument("--tag", type=str, default="b0")
    s_init.add_argument("--shift", action="store_true", help="Inject distribution shift & anomaly burst")

    s_run = sub.add_parser("run", help="Run governed DAG micro-batch into Apache Iceberg + OpenLineage + OTel")
    s_run.add_argument(
        "--purpose",
        type=str,
        default=PurposeScope.ML_TRAINING.value,
        choices=[ps.value for ps in PurposeScope],
    )
    s_run.add_argument("--max-records", type=int, default=10000)

    s_query = sub.add_parser("query", help="Run read-only DuckDB SQL over an Apache Iceberg snapshot")
    s_query.add_argument("--purpose", type=str, default=PurposeScope.ML_TRAINING.value)
    s_query.add_argument("--snapshot-id", type=int, default=None)
    s_query.add_argument("sql", type=str)

    s_lin = sub.add_parser("lineage", help="Inspect OpenLineage column provenance")
    s_lin.add_argument("--purpose", type=str, default=PurposeScope.ML_TRAINING.value)
    s_lin.add_argument("--column", type=str, default="subject_token")

    sub.add_parser("snowflake-ddl", help="Compile & sqlglot-validate Snowflake Iceberg + Governance DDL")

    s_bench = sub.add_parser("bench", help="Run reproducible multi-scale throughput, zero-leak & drift benchmarks")
    s_bench.add_argument("--strict", action="store_true")
    s_bench.add_argument("--svg", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    policy = load_policy(args.policy)

    if args.cmd == "init":
        orch = GovernancePipelineOrchestrator(args.data_dir, policy)
        bundle = generate_synthetic_stream(
            count=args.count,
            seed=args.seed,
            batch_tag=args.tag,
            distribution_shift=args.shift,
            include_edge_cases=True,
        )
        part_counts = orch.stream.produce_events(bundle.events)
        for key, raw in bundle.malformed_payloads:
            orch.stream.produce_raw(key, raw)
        orch.telemetry.shutdown()
        print(
            json.dumps(
                {
                    "produced_events": len(bundle.events),
                    "malformed_injected": len(bundle.malformed_payloads),
                    "partitions": part_counts,
                    "distribution_shift": args.shift,
                },
                indent=2,
            )
        )
        return 0

    if args.cmd == "run":
        orch = GovernancePipelineOrchestrator(args.data_dir, policy)
        rep, drift = orch.run_microbatch(PurposeScope(args.purpose), max_records=args.max_records)
        orch.telemetry.shutdown()
        print(
            json.dumps(
                {"pipeline_report": rep.model_dump(mode="json"), "drift_report": drift.model_dump(mode="json")},
                indent=2,
            )
        )
        return 0

    if args.cmd == "query":
        lh = IcebergLakehouse(args.data_dir / "lakehouse")
        rows = lh.query_sql(PurposeScope(args.purpose), args.sql, snapshot_id=args.snapshot_id)
        print(json.dumps(rows, indent=2, default=str))
        return 0

    if args.cmd == "lineage":
        tracker = LineageTracker(args.data_dir)
        table_id = IcebergLakehouse.table_identifier(PurposeScope(args.purpose))
        provenance = tracker.trace_column_provenance(table_id, args.column)
        print(json.dumps(provenance, indent=2))
        return 0

    if args.cmd == "snowflake-ddl":
        stmts = compile_snowflake_governance_ddl(policy)
        print(";\n\n".join(stmts) + ";")
        return 0

    if args.cmd == "bench":
        summary = run_benchmark(args.policy, svg_out=args.svg, strict=args.strict)
        print(json.dumps(asdict(summary), indent=2))
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
