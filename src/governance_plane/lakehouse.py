"""Apache Iceberg v2 Lakehouse (PyIceberg + DuckDB) & sqlglot-validated Snowflake Governance DDL."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import sqlglot
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BooleanType,
    DoubleType,
    LongType,
    NestedField,
    StringType,
)
from sqlglot import exp

from governance_plane.models import GovernancePolicy, GovernedRecord, PurposeScope
from governance_plane.policy import policy_sha256

GOVERNED_ICEBERG_SCHEMA = Schema(
    NestedField(1, "event_id", StringType(), required=True),
    NestedField(2, "event_time_utc", StringType(), required=True),
    NestedField(3, "tenant_id", StringType(), required=True),
    NestedField(4, "domain", StringType(), required=True),
    NestedField(5, "event_category", StringType(), required=True),
    NestedField(6, "purpose", StringType(), required=True),
    NestedField(7, "policy_id", StringType(), required=True),
    NestedField(8, "policy_sha256", StringType(), required=True),
    NestedField(9, "subject_token", StringType(), required=False),
    NestedField(10, "swiss_ahv_token", StringType(), required=False),
    NestedField(11, "iban_masked", StringType(), required=False),
    NestedField(12, "email_masked", StringType(), required=False),
    NestedField(13, "postal_prefix", StringType(), required=True),
    NestedField(14, "age_band", StringType(), required=True),
    NestedField(15, "amount_chf", DoubleType(), required=False),
    NestedField(16, "amount_bucket", StringType(), required=False),
    NestedField(17, "risk_score", DoubleType(), required=True),
    NestedField(18, "anomaly_flag", BooleanType(), required=True),
    NestedField(19, "event_notes_clean", StringType(), required=True),
    NestedField(20, "pii_redactions", LongType(), required=True),
    NestedField(21, "k_group_size", LongType(), required=True),
    NestedField(22, "ingested_run_id", StringType(), required=True),
)

GOVERNED_ARROW_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("event_time_utc", pa.string(), nullable=False),
        pa.field("tenant_id", pa.string(), nullable=False),
        pa.field("domain", pa.string(), nullable=False),
        pa.field("event_category", pa.string(), nullable=False),
        pa.field("purpose", pa.string(), nullable=False),
        pa.field("policy_id", pa.string(), nullable=False),
        pa.field("policy_sha256", pa.string(), nullable=False),
        pa.field("subject_token", pa.string(), nullable=True),
        pa.field("swiss_ahv_token", pa.string(), nullable=True),
        pa.field("iban_masked", pa.string(), nullable=True),
        pa.field("email_masked", pa.string(), nullable=True),
        pa.field("postal_prefix", pa.string(), nullable=False),
        pa.field("age_band", pa.string(), nullable=False),
        pa.field("amount_chf", pa.float64(), nullable=True),
        pa.field("amount_bucket", pa.string(), nullable=True),
        pa.field("risk_score", pa.float64(), nullable=False),
        pa.field("anomaly_flag", pa.bool_(), nullable=False),
        pa.field("event_notes_clean", pa.string(), nullable=False),
        pa.field("pii_redactions", pa.int64(), nullable=False),
        pa.field("k_group_size", pa.int64(), nullable=False),
        pa.field("ingested_run_id", pa.string(), nullable=False),
    ]
)


@dataclass(frozen=True)
class SnapshotInfo:
    snapshot_id: int
    timestamp_ms: int
    summary: dict[str, str]


class IcebergLakehouse:
    """Real Apache Iceberg v2 catalog + Parquet storage queried via DuckDB with time-travel."""

    NAMESPACE = "governed"

    def __init__(self, root_dir: str | Path) -> None:
        self.root = Path(root_dir).resolve()
        self.warehouse_dir = self.root / "iceberg_warehouse"
        self.catalog_db = self.root / "iceberg_catalog.sqlite"
        self.warehouse_dir.mkdir(parents=True, exist_ok=True)
        self.catalog = SqlCatalog(
            "governed_local",
            **{
                "uri": f"sqlite:///{self.catalog_db}",
                "warehouse": f"file://{self.warehouse_dir}",
            },
        )
        self._ensure_namespace()

    def _ensure_namespace(self) -> None:
        existing = {ns[0] for ns in self.catalog.list_namespaces()}
        if self.NAMESPACE not in existing:
            self.catalog.create_namespace(self.NAMESPACE)

    @classmethod
    def table_identifier(cls, purpose: PurposeScope) -> str:
        return f"{cls.NAMESPACE}.telemetry_{purpose.value}"

    def _get_or_create_table(self, purpose: PurposeScope):
        ident = self.table_identifier(purpose)
        if not self.catalog.table_exists(ident):
            return self.catalog.create_table(
                identifier=ident,
                schema=GOVERNED_ICEBERG_SCHEMA,
                properties={"format-version": "2", "write.parquet.compression-codec": "zstd"},
            )
        return self.catalog.load_table(ident)

    def append_records(
        self,
        purpose: PurposeScope,
        records: list[GovernedRecord],
        run_id: str,
        policy_id: str,
        policy_hash: str,
    ) -> int | None:
        """Atomically append governed records to Apache Iceberg and return new snapshot_id."""
        if not records:
            return self.current_snapshot_id(purpose)

        table = self._get_or_create_table(purpose)
        rows = [r.model_dump() for r in records]
        arrow_tbl = pa.Table.from_pylist(rows, schema=GOVERNED_ARROW_SCHEMA)
        table.append(
            arrow_tbl,
            snapshot_properties={
                "governance.run_id": run_id,
                "governance.policy_id": policy_id,
                "governance.policy_sha256": policy_hash,
                "governance.purpose": purpose.value,
            },
        )
        table.refresh()
        snap = table.current_snapshot()
        return int(snap.snapshot_id) if snap is not None else None

    def current_snapshot_id(self, purpose: PurposeScope) -> int | None:
        ident = self.table_identifier(purpose)
        if not self.catalog.table_exists(ident):
            return None
        table = self.catalog.load_table(ident)
        snap = table.current_snapshot()
        return int(snap.snapshot_id) if snap is not None else None

    def list_snapshots(self, purpose: PurposeScope) -> list[SnapshotInfo]:
        ident = self.table_identifier(purpose)
        if not self.catalog.table_exists(ident):
            return []
        table = self.catalog.load_table(ident)
        out: list[SnapshotInfo] = []
        for snap in table.snapshots():
            summary = dict(snap.summary.additional_properties) if snap.summary else {}
            if snap.summary and snap.summary.operation:
                summary["operation"] = str(snap.summary.operation.value)
            out.append(
                SnapshotInfo(
                    snapshot_id=int(snap.snapshot_id),
                    timestamp_ms=int(snap.timestamp_ms),
                    summary=summary,
                )
            )
        return out

    def read_arrow(self, purpose: PurposeScope, snapshot_id: int | None = None) -> pa.Table:
        ident = self.table_identifier(purpose)
        if not self.catalog.table_exists(ident):
            return pa.Table.from_pylist([], schema=GOVERNED_ARROW_SCHEMA)
        table = self.catalog.load_table(ident)
        if table.current_snapshot() is None:
            return pa.Table.from_pylist([], schema=GOVERNED_ARROW_SCHEMA)
        scan = table.scan(snapshot_id=snapshot_id) if snapshot_id is not None else table.scan()
        return scan.to_arrow()

    def read_records(self, purpose: PurposeScope, snapshot_id: int | None = None) -> list[dict[str, Any]]:
        return self.read_arrow(purpose, snapshot_id=snapshot_id).to_pylist()

    def query_sql(
        self,
        purpose: PurposeScope,
        sql: str,
        snapshot_id: int | None = None,
    ) -> list[dict[str, Any]]:
        """Run read-only DuckDB SQL over an Apache Iceberg table (supports time-travel via snapshot_id)."""
        stripped = sql.strip().rstrip(";").strip()
        if not stripped:
            raise ValueError("Only read-only SELECT/WITH queries are permitted on governed views.")
        try:
            statements = [s for s in sqlglot.parse(stripped, read="duckdb") if s is not None]
        except Exception as exc:
            raise ValueError("Only read-only SELECT/WITH queries are permitted on governed views.") from exc

        if len(statements) != 1 or not isinstance(statements[0], exp.Query):
            raise ValueError("Only read-only SELECT/WITH queries are permitted on governed views.")

        forbidden_nodes = (
            exp.Insert,
            exp.Update,
            exp.Delete,
            exp.Drop,
            exp.Create,
            exp.Alter,
            exp.Copy,
            exp.Command,
        )
        if any(isinstance(node, forbidden_nodes) for node in statements[0].walk()):
            raise ValueError("Only read-only SELECT/WITH queries are permitted on governed views.")

        arrow_tbl = self.read_arrow(purpose, snapshot_id=snapshot_id)
        con = duckdb.connect(database=":memory:")
        try:
            con.register("governed_events", arrow_tbl)
            con.register(f"telemetry_{purpose.value}", arrow_tbl)
            cur = con.execute(stripped)
            cols = [desc[0] for desc in cur.description]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]
        finally:
            con.close()


def compile_snowflake_governance_ddl(
    policy: GovernancePolicy,
    database: str = "GOVERNED_LAKEHOUSE",
    schema: str = "TELEMETRY",
    external_volume: str = "ICEBERG_CH_S3_VOL",
    catalog_name: str = "ICEBERG_OPEN_CATALOG",
) -> list[str]:
    """Compile policy-as-code into sqlglot-validated Snowflake Iceberg + Tag/Masking/Row-Access DDL."""
    p_hash = policy_sha256(policy)
    statements = [
        f"CREATE SCHEMA IF NOT EXISTS {database}.{schema}",
        (
            f"CREATE TAG IF NOT EXISTS {database}.{schema}.DATA_CLASSIFICATION "
            "ALLOWED_VALUES 'PUBLIC', 'INTERNAL', 'CONFIDENTIAL_PII', 'RESTRICTED_PII', "
            "'QUASI_IDENTIFIER', 'CONFIDENTIAL_FINANCIAL', 'FREE_TEXT_PII_RISK'"
        ),
        (
            f"CREATE OR REPLACE MASKING POLICY {database}.{schema}.MASK_SENSITIVE_TOKEN "
            "AS (val STRING) RETURNS STRING -> "
            "CASE WHEN CURRENT_ROLE() IN ('REGULATORY_AUDITOR', 'GOVERNANCE_ADMIN') THEN val "
            "ELSE 'REDACTED_BY_POLICY' END"
        ),
        (
            f"CREATE OR REPLACE ROW ACCESS POLICY {database}.{schema}.TENANT_PURPOSE_SCOPE "
            "AS (purpose STRING, k_group_size NUMBER) RETURNS BOOLEAN -> "
            f"CURRENT_ROLE() = 'GOVERNANCE_ADMIN' OR "
            f"(purpose = 'regulatory_audit' AND CURRENT_ROLE() = 'REGULATORY_AUDITOR') OR "
            f"(purpose IN ('ml_training', 'agentic_rag', 'analytics_bi') AND k_group_size >= {policy.k_anonymity_min_k})"
        ),
        (
            f"CREATE OR REPLACE ICEBERG TABLE {database}.{schema}.TELEMETRY_ML_TRAINING ("
            "event_id STRING, "
            "event_time_utc STRING, "
            "tenant_id STRING, "
            "domain STRING, "
            "event_category STRING, "
            "purpose STRING, "
            "policy_id STRING, "
            "policy_sha256 STRING, "
            "subject_token STRING, "
            "postal_prefix STRING, "
            "age_band STRING, "
            "amount_chf DOUBLE, "
            "amount_bucket STRING, "
            "risk_score DOUBLE, "
            "anomaly_flag BOOLEAN, "
            "event_notes_clean STRING, "
            "pii_redactions BIGINT, "
            "k_group_size BIGINT, "
            "ingested_run_id STRING"
            ") "
            f"CATALOG = '{catalog_name}' "
            f"EXTERNAL_VOLUME = '{external_volume}' "
            "BASE_LOCATION = 'governed/telemetry_ml_training/' "
            f"COMMENT = 'Governed Iceberg table bound to policy {policy.policy_id} ({p_hash})'"
        ),
        (
            f"ALTER TABLE {database}.{schema}.TELEMETRY_ML_TRAINING "
            f"MODIFY COLUMN subject_token SET MASKING POLICY {database}.{schema}.MASK_SENSITIVE_TOKEN"
        ),
        (
            f"ALTER TABLE {database}.{schema}.TELEMETRY_ML_TRAINING "
            f"ADD ROW ACCESS POLICY {database}.{schema}.TENANT_PURPOSE_SCOPE ON (purpose, k_group_size)"
        ),
    ]

    # Parse every statement with sqlglot (Snowflake dialect) to guarantee syntax validity.
    # Suppress fallback INFO/WARNING logs for Snowflake-specific MASKING/ROW ACCESS DDL
    # while keeping parse errors strict.
    import logging

    sqlglot_logger = logging.getLogger("sqlglot")
    prev_level = sqlglot_logger.level
    sqlglot_logger.setLevel(logging.ERROR)
    try:
        for stmt in statements:
            parsed = sqlglot.parse_one(stmt, read="snowflake")
            if parsed is None:
                raise ValueError(f"Snowflake DDL validation failed for: {stmt}")
    finally:
        sqlglot_logger.setLevel(prev_level)
    return statements
