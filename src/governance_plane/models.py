"""Typed Pydantic v2 domain models for the Lakehouse Governance Control Plane."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class PurposeScope(StrEnum):
    ML_TRAINING = "ml_training"
    AGENTIC_RAG = "agentic_rag"
    ANALYTICS_BI = "analytics_bi"
    REGULATORY_AUDIT = "regulatory_audit"


class FieldAction(StrEnum):
    KEEP = "KEEP"
    DROP = "DROP"
    PSEUDONYMIZE = "PSEUDONYMIZE"
    MASK_LAST4 = "MASK_LAST4"
    MASK_DOMAIN = "MASK_DOMAIN"
    GENERALIZE_PREFIX2 = "GENERALIZE_PREFIX2"
    GENERALIZE_DECADE = "GENERALIZE_DECADE"
    BUCKET_AMOUNT = "BUCKET_AMOUNT"
    REDACT_FREE_TEXT = "REDACT_FREE_TEXT"


class FieldPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    classification: str
    action_by_purpose: dict[PurposeScope, FieldAction]


class DriftThresholds(BaseModel):
    model_config = ConfigDict(extra="forbid")

    psi_warn: float = Field(default=0.15, ge=0.0)
    psi_critical: float = Field(default=0.25, ge=0.0)
    ks_critical: float = Field(default=0.18, ge=0.0, le=1.0)
    null_rate_max: float = Field(default=0.05, ge=0.0, le=1.0)
    anomaly_rate_critical: float = Field(default=0.12, ge=0.0, le=1.0)


class GovernancePolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: str
    policy_id: str
    organization: str
    jurisdictions: list[str]
    k_anonymity_min_k: int = Field(default=5, ge=1)
    l_diversity_min_l: int = Field(default=2, ge=1)
    late_event_watermark_seconds: int = Field(default=300, ge=0)
    quarantine_on_revoked_consent: bool = True
    quarantine_on_unredacted_pii_in_text: bool = True
    fields: list[FieldPolicy]
    drift_thresholds: DriftThresholds = Field(default_factory=DriftThresholds)

    def field_map(self) -> dict[str, FieldPolicy]:
        return {f.name: f for f in self.fields}


class TelemetryEvent(BaseModel):
    """Canonical inbound operational / regulated telemetry event (100% synthetic)."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=4)
    event_time: datetime
    tenant_id: str = Field(min_length=2)
    domain: Literal["finance_ops", "clinical_research", "anti_abuse"]
    event_category: str = Field(min_length=2)
    subject_id: str
    swiss_ahv: str | None = None
    iban: str | None = None
    email: str | None = None
    postal_code: str = Field(min_length=4, max_length=10)
    age_years: int = Field(ge=18, le=120)
    amount_chf: float = Field(ge=0.0)
    risk_score: float = Field(ge=0.0, le=1.0)
    anomaly_flag: bool = False
    consent_status: Literal["GRANTED", "REVOKED", "EXPIRED"] = "GRANTED"
    consent_expires_at: datetime
    allowed_purposes: list[PurposeScope]
    event_notes: str = ""


class DLQRecord(BaseModel):
    """Structured dead-letter / quarantine record with failure provenance."""

    model_config = ConfigDict(extra="forbid")

    dlq_id: str
    partition: int
    offset: int
    reason_code: str
    detail: str
    recorded_at: datetime
    event_id: str | None = None
    tenant_id: str | None = None
    payload_sha256: str


class GovernedRecord(BaseModel):
    """Governed, purpose-scoped, de-identified record committed to Apache Iceberg."""

    model_config = ConfigDict(extra="forbid")

    event_id: str
    event_time_utc: str
    tenant_id: str
    domain: str
    event_category: str
    purpose: str
    policy_id: str
    policy_sha256: str
    subject_token: str | None = None
    swiss_ahv_token: str | None = None
    iban_masked: str | None = None
    email_masked: str | None = None
    postal_prefix: str
    age_band: str
    amount_chf: float | None = None
    amount_bucket: str | None = None
    risk_score: float
    anomaly_flag: bool
    event_notes_clean: str
    pii_redactions: int = 0
    k_group_size: int = 0
    ingested_run_id: str


class DriftMetricDetail(BaseModel):
    model_config = ConfigDict(extra="forbid")

    feature: str
    psi: float
    ks_statistic: float
    baseline_mean: float
    current_mean: float
    null_rate: float
    status: Literal["OK", "WARN", "CRITICAL"]


class DriftReport(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: str
    purpose: PurposeScope
    baseline_snapshot_id: int | None
    current_snapshot_id: int | None
    baseline_count: int
    current_count: int
    anomaly_rate: float
    metrics: list[DriftMetricDetail]
    overall_status: Literal["OK", "WARN", "CRITICAL"]
    retrain_triggered: bool
    trigger_reasons: list[str]


class TaskRunStatus(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_name: str
    status: Literal["SUCCESS", "FAILED", "SKIPPED"]
    attempts: int
    duration_ms: float
    metadata: dict[str, Any] = Field(default_factory=dict)


class PipelineRunReport(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: str
    purpose: PurposeScope
    policy_id: str
    policy_sha256: str
    raw_consumed: int
    duplicates_skipped: int
    late_events_routed: int
    quarantined_consent: int
    quarantined_k_anon: int
    quarantined_malformed: int
    quarantined_injection: int
    governed_committed: int
    iceberg_snapshot_id: int | None
    zero_leak_passed: bool
    zero_leak_violations: int
    drift_status: Literal["OK", "WARN", "CRITICAL"]
    retrain_triggered: bool
    otel_span_count: int
    lineage_events_emitted: int
    total_duration_ms: float
    tasks: list[TaskRunStatus]
