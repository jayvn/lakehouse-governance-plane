"""Tests for real Apache Iceberg v2 storage, DuckDB SQL guards, time-travel & Snowflake DDL."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from governance_plane.lakehouse import IcebergLakehouse, compile_snowflake_governance_ddl
from governance_plane.models import GovernedRecord, PurposeScope
from governance_plane.policy import load_policy

POLICY_PATH = Path(__file__).resolve().parent.parent / "policies" / "governance.yaml"


def _rec(event_id: str, amount: float = 1000.0, risk: float = 0.2) -> GovernedRecord:
    return GovernedRecord(
        event_id=event_id,
        event_time_utc=datetime(2026, 9, 15, 10, 0, 0, tzinfo=UTC).isoformat(),
        tenant_id="ch-zurich-wealth",
        domain="finance_ops",
        event_category="settlement",
        purpose=PurposeScope.ML_TRAINING.value,
        policy_id="ch-eu-governed-lakehouse-v1",
        policy_sha256="abc123def456",
        subject_token="tok_subj_0123456789abcdef0123",
        postal_prefix="80**",
        age_band="30-39",
        amount_chf=amount,
        amount_bucket="1k-10k_CHF",
        risk_score=risk,
        anomaly_flag=False,
        event_notes_clean="Clean note",
        pii_redactions=0,
        k_group_size=12,
        ingested_run_id="run-1",
    )


def test_iceberg_append_time_travel_and_duckdb_readonly_guard(tmp_path: Path) -> None:
    lh = IcebergLakehouse(tmp_path / "lakehouse")

    snap1 = lh.append_records(
        PurposeScope.ML_TRAINING,
        [_rec("r-1"), _rec("r-2")],
        run_id="run-1",
        policy_id="ch-eu-governed-lakehouse-v1",
        policy_hash="p1",
    )
    snap2 = lh.append_records(
        PurposeScope.ML_TRAINING,
        [_rec("r-3"), _rec("r-4"), _rec("r-5")],
        run_id="run-2",
        policy_id="ch-eu-governed-lakehouse-v1",
        policy_hash="p1",
    )
    assert snap1 is not None
    assert snap2 is not None
    assert snap1 != snap2

    snaps = lh.list_snapshots(PurposeScope.ML_TRAINING)
    assert len(snaps) == 2

    # Time-travel query to snapshot 1 sees 2 rows; latest snapshot 2 sees 5 rows
    rows_v1 = lh.query_sql(PurposeScope.ML_TRAINING, "SELECT COUNT(*) AS n FROM governed_events", snapshot_id=snap1)
    rows_v2 = lh.query_sql(PurposeScope.ML_TRAINING, "SELECT COUNT(*) AS n FROM governed_events", snapshot_id=snap2)
    assert rows_v1[0]["n"] == 2
    assert rows_v2[0]["n"] == 5

    # WITH CTE read-only query succeeds
    cte_rows = lh.query_sql(
        PurposeScope.ML_TRAINING,
        "WITH s AS (SELECT event_id FROM governed_events) SELECT COUNT(*) AS n FROM s",
        snapshot_id=snap2,
    )
    assert cte_rows[0]["n"] == 5

    # Read-only SQL guard rejects DDL/DML and stacked multi-statement mutations
    with pytest.raises(ValueError, match="read-only"):
        lh.query_sql(PurposeScope.ML_TRAINING, "DELETE FROM governed_events")

    with pytest.raises(ValueError, match="read-only"):
        lh.query_sql(PurposeScope.ML_TRAINING, "SELECT 1; DROP TABLE governed_events")

    with pytest.raises(ValueError, match="read-only"):
        lh.query_sql(PurposeScope.ML_TRAINING, "COPY (SELECT * FROM governed_events) TO '/tmp/exfil.csv'")


def test_snowflake_governance_ddl_compiler() -> None:
    policy = load_policy(POLICY_PATH)
    stmts = compile_snowflake_governance_ddl(policy)
    assert len(stmts) == 7
    joined = "\n".join(stmts)
    assert "CREATE TAG IF NOT EXISTS" in joined
    assert "CREATE OR REPLACE MASKING POLICY" in joined
    assert "CREATE OR REPLACE ROW ACCESS POLICY" in joined
    assert "CREATE OR REPLACE ICEBERG TABLE" in joined
    assert "SET MASKING POLICY" in joined
    assert "ADD ROW ACCESS POLICY" in joined
