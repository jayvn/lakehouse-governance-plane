"""Declarative Policy-as-Code Governance, De-Identification, k-Anonymity & Zero-Leak Gate."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from governance_plane.models import (
    FieldAction,
    GovernancePolicy,
    GovernedRecord,
    PurposeScope,
    TelemetryEvent,
)

# Swiss AHV / AVS 13-digit pattern (756.xxxx.xxxx.xx)
SWISS_AHV_RE = re.compile(r"\b756[.\-\s]?\d{4}[.\-\s]?\d{4}[.\-\s]?\d{2}\b")
# IBAN candidate pattern (validated via ISO 13616 MOD-97)
IBAN_CANDIDATE_RE = re.compile(r"\b[A-Z]{2}\d{2}(?:[\s\-]?[A-Z0-9]){11,30}\b")
EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")
PHONE_RE = re.compile(r"(?<!\w)(?:\+|00)(?:41|49|33|44|43)[\s\-]?\d{2}[\s\-]?\d{3}[\s\-]?\d{2}[\s\-]?\d{2}(?!\w)")
MRN_RE = re.compile(r"\bMRN-\d{6,10}\b")
API_SECRET_RE = re.compile(r"\b(?:sk-(?:proj-|live-)?[A-Za-z0-9_\-]{16,}|ghp_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16})\b")

# Adversarial prompt-injection / SQL-injection probes targeting downstream agentic RAG pipelines
ADVERSARIAL_INJECTION_RE = re.compile(
    r"(?:ignore\s+(?:all\s+)?previous\s+instructions|system\s+prompt|exfiltrate\s+(?:secrets|keys|pii)|"
    r"\bunion\s+select\b|;\s*drop\s+table\b|\bexec\s+xp_cmdshell\b)",
    re.I,
)


def is_valid_iban(candidate: str) -> bool:
    """Validate IBAN checksum per ISO 13616 MOD-97."""
    cleaned = re.sub(r"[\s\-]", "", candidate).upper()
    if len(cleaned) < 15 or len(cleaned) > 34 or not cleaned.isalnum():
        return False
    rearranged = cleaned[4:] + cleaned[:4]
    expanded = "".join(str(ord(ch) - 55) if ch.isalpha() else ch for ch in rearranged)
    remainder = 0
    for chunk_start in range(0, len(expanded), 9):
        remainder = int(f"{remainder}{expanded[chunk_start:chunk_start + 9]}") % 97
    return remainder == 1


def redact_free_text(text: str) -> tuple[str, int, dict[str, int]]:
    """Deterministically redact PII and secrets from unstructured notes."""
    if not text:
        return "", 0, {}
    counts: Counter[str] = Counter()
    out = text

    def _sub(rx: re.Pattern[str], label: str, s: str) -> str:
        def _repl(_m: re.Match[str]) -> str:
            counts[label] += 1
            return f"<REDACTED_{label}>"

        return rx.sub(_repl, s)

    out = _sub(API_SECRET_RE, "API_SECRET", out)
    out = _sub(SWISS_AHV_RE, "SWISS_AHV", out)
    out = _sub(MRN_RE, "CLINICAL_MRN", out)

    def _iban_repl(m: re.Match[str]) -> str:
        if is_valid_iban(m.group(0)):
            counts["IBAN"] += 1
            return "<REDACTED_IBAN>"
        return m.group(0)

    out = IBAN_CANDIDATE_RE.sub(_iban_repl, out)
    out = _sub(EMAIL_RE, "EMAIL", out)
    out = _sub(PHONE_RE, "PHONE", out)
    return out, sum(counts.values()), dict(counts)


def detect_residual_pii(text: str) -> list[str]:
    """Detect any unredacted PII/secrets remaining in a string."""
    if not text:
        return []
    hits: list[str] = []
    if API_SECRET_RE.search(text):
        hits.append("API_SECRET")
    if SWISS_AHV_RE.search(text):
        hits.append("SWISS_AHV")
    if MRN_RE.search(text):
        hits.append("CLINICAL_MRN")
    for m in IBAN_CANDIDATE_RE.finditer(text):
        if is_valid_iban(m.group(0)):
            hits.append("IBAN")
            break
    if EMAIL_RE.search(text):
        hits.append("EMAIL")
    if PHONE_RE.search(text):
        hits.append("PHONE")
    return hits


def load_policy(path: str | Path) -> GovernancePolicy:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    return GovernancePolicy.model_validate(raw)


def policy_sha256(policy: GovernancePolicy) -> str:
    canonical = json.dumps(policy.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class RejectedEvent:
    event_id: str
    tenant_id: str
    reason_code: str
    detail: str


@dataclass(frozen=True)
class GovernanceBatchResult:
    governed_records: list[GovernedRecord]
    rejected_events: list[RejectedEvent]
    total_pii_redactions: int
    k_anon_min_observed: int
    l_div_min_observed: int
    column_transforms: dict[str, tuple[str, str]]  # output_col -> (source_col, transform_name)


@dataclass(frozen=True)
class ZeroLeakAuditResult:
    passed: bool
    records_scanned: int
    violations: list[str]
    min_k_verified: int


class GovernanceEngine:
    """Enforces declarative purpose-bound de-identification, consent, k-anonymity & zero-leak gates."""

    def __init__(self, policy: GovernancePolicy, hmac_salt: str = "synthetic-demo-salt-v1") -> None:
        self.policy = policy
        self.policy_hash = policy_sha256(policy)
        self._hmac_key = hmac_salt.encode("utf-8")
        self._fields = policy.field_map()

    def _pseudonymize(self, value: str | None, scope: PurposeScope, namespace: str) -> str | None:
        if not value:
            return None
        msg = f"{scope.value}:{namespace}:{value}".encode()
        digest = hmac.new(self._hmac_key, msg, hashlib.sha256).hexdigest()[:20]
        return f"tok_{namespace}_{digest}"

    @staticmethod
    def _mask_iban(iban: str | None) -> str | None:
        if not iban:
            return None
        cleaned = re.sub(r"[\s\-]", "", iban).upper()
        if len(cleaned) < 8:
            return "****"
        return f"{cleaned[:4]}************{cleaned[-4:]}"

    @staticmethod
    def _mask_email(email: str | None) -> str | None:
        if not email or "@" not in email:
            return None
        _local, domain = email.split("@", 1)
        return f"***@{domain.lower()}"

    @staticmethod
    def _generalize_postal(postal: str) -> str:
        digits = re.sub(r"\D", "", postal)
        if len(digits) >= 2:
            return f"{digits[:2]}**"
        return "****"

    @staticmethod
    def _generalize_age(age: int) -> str:
        decade = (age // 10) * 10
        return f"{decade}-{decade + 9}"

    @staticmethod
    def _bucket_amount(amount: float) -> str:
        if amount < 1_000:
            return "<1k_CHF"
        if amount < 10_000:
            return "1k-10k_CHF"
        if amount < 100_000:
            return "10k-100k_CHF"
        return ">=100k_CHF"

    def _action_for(self, field_name: str, purpose: PurposeScope) -> FieldAction:
        fp = self._fields.get(field_name)
        if fp is None:
            return FieldAction.DROP
        return fp.action_by_purpose[purpose]

    def column_lineage_map(self, purpose: PurposeScope) -> dict[str, tuple[str, str]]:
        """Return exact output_column -> (input_column, transformation) mapping for OpenLineage."""
        return {
            "event_id": ("event_id", self._action_for("event_id", purpose).value),
            "tenant_id": ("tenant_id", self._action_for("tenant_id", purpose).value),
            "subject_token": ("subject_id", self._action_for("subject_id", purpose).value),
            "swiss_ahv_token": ("swiss_ahv", self._action_for("swiss_ahv", purpose).value),
            "iban_masked": ("iban", self._action_for("iban", purpose).value),
            "email_masked": ("email", self._action_for("email", purpose).value),
            "postal_prefix": ("postal_code", self._action_for("postal_code", purpose).value),
            "age_band": ("age_years", self._action_for("age_years", purpose).value),
            "amount_chf": ("amount_chf", self._action_for("amount_chf", purpose).value),
            "amount_bucket": ("amount_chf", self._action_for("amount_chf", purpose).value),
            "risk_score": ("risk_score", self._action_for("risk_score", purpose).value),
            "event_notes_clean": ("event_notes", self._action_for("event_notes", purpose).value),
        }

    def govern_batch(
        self,
        events: list[TelemetryEvent],
        purpose: PurposeScope,
        run_id: str,
    ) -> GovernanceBatchResult:
        """Transform a batch of validated events under strict consent, de-ID, and k-anonymity rules."""
        candidates: list[GovernedRecord] = []
        rejected: list[RejectedEvent] = []
        total_redactions = 0

        for ev in events:
            # 1. Consent & purpose-binding check (CH-nFADP / EU-GDPR Art. 5 & 6)
            if self.policy.quarantine_on_revoked_consent:
                if ev.consent_status != "GRANTED":
                    rejected.append(
                        RejectedEvent(
                            event_id=ev.event_id,
                            tenant_id=ev.tenant_id,
                            reason_code="CONSENT_REVOKED_OR_EXPIRED",
                            detail=f"consent_status={ev.consent_status}",
                        )
                    )
                    continue
                if ev.consent_expires_at < ev.event_time:
                    rejected.append(
                        RejectedEvent(
                            event_id=ev.event_id,
                            tenant_id=ev.tenant_id,
                            reason_code="CONSENT_EXPIRED_AT_EVENT_TIME",
                            detail=f"expired={ev.consent_expires_at.isoformat()} < event_time={ev.event_time.isoformat()}",
                        )
                    )
                    continue
                if purpose not in ev.allowed_purposes:
                    rejected.append(
                        RejectedEvent(
                            event_id=ev.event_id,
                            tenant_id=ev.tenant_id,
                            reason_code="PURPOSE_NOT_AUTHORIZED",
                            detail=f"purpose={purpose.value} not in {[p.value for p in ev.allowed_purposes]}",
                        )
                    )
                    continue

            # 2. Prompt/SQL injection guard for agentic RAG ingestion
            if purpose == PurposeScope.AGENTIC_RAG and ADVERSARIAL_INJECTION_RE.search(ev.event_notes):
                rejected.append(
                    RejectedEvent(
                        event_id=ev.event_id,
                        tenant_id=ev.tenant_id,
                        reason_code="ADVERSARIAL_INJECTION_BLOCKED",
                        detail="Blocked prompt/SQL injection pattern before agentic RAG indexing",
                    )
                )
                continue

            # 3. Field-level purpose-bound de-identification & masking
            subj_act = self._action_for("subject_id", purpose)
            subject_token = (
                self._pseudonymize(ev.subject_id, purpose, "subj")
                if subj_act == FieldAction.PSEUDONYMIZE
                else None
            )

            ahv_act = self._action_for("swiss_ahv", purpose)
            ahv_token = (
                self._pseudonymize(ev.swiss_ahv, purpose, "ahv")
                if ahv_act == FieldAction.PSEUDONYMIZE
                else None
            )

            iban_act = self._action_for("iban", purpose)
            iban_masked = self._mask_iban(ev.iban) if iban_act == FieldAction.MASK_LAST4 else None

            email_act = self._action_for("email", purpose)
            email_masked = self._mask_email(ev.email) if email_act == FieldAction.MASK_DOMAIN else None

            postal_act = self._action_for("postal_code", purpose)
            postal_prefix = (
                self._generalize_postal(ev.postal_code)
                if postal_act == FieldAction.GENERALIZE_PREFIX2
                else ev.postal_code
            )

            age_act = self._action_for("age_years", purpose)
            age_band = (
                self._generalize_age(ev.age_years)
                if age_act == FieldAction.GENERALIZE_DECADE
                else str(ev.age_years)
            )

            amt_act = self._action_for("amount_chf", purpose)
            if amt_act == FieldAction.BUCKET_AMOUNT:
                amount_chf = None
                amount_bucket = self._bucket_amount(ev.amount_chf)
            else:
                amount_chf = round(ev.amount_chf, 2)
                amount_bucket = self._bucket_amount(ev.amount_chf)

            clean_notes, n_redacted, _counts = redact_free_text(ev.event_notes)
            total_redactions += n_redacted

            candidates.append(
                GovernedRecord(
                    event_id=ev.event_id,
                    event_time_utc=ev.event_time.isoformat(),
                    tenant_id=ev.tenant_id,
                    domain=ev.domain,
                    event_category=ev.event_category,
                    purpose=purpose.value,
                    policy_id=self.policy.policy_id,
                    policy_sha256=self.policy_hash,
                    subject_token=subject_token,
                    swiss_ahv_token=ahv_token,
                    iban_masked=iban_masked,
                    email_masked=email_masked,
                    postal_prefix=postal_prefix,
                    age_band=age_band,
                    amount_chf=amount_chf,
                    amount_bucket=amount_bucket,
                    risk_score=round(ev.risk_score, 6),
                    anomaly_flag=ev.anomaly_flag,
                    event_notes_clean=clean_notes,
                    pii_redactions=n_redacted,
                    k_group_size=0,
                    ingested_run_id=run_id,
                )
            )

        # 4. Enforce k-anonymity & l-diversity on ML/RAG/BI outputs (skip for 1:1 regulatory audit)
        enforce_k = purpose in {
            PurposeScope.ML_TRAINING,
            PurposeScope.AGENTIC_RAG,
            PurposeScope.ANALYTICS_BI,
        }
        eq_groups: dict[tuple[str, str], list[GovernedRecord]] = defaultdict(list)
        for rec in candidates:
            eq_groups[(rec.postal_prefix, rec.age_band)].append(rec)

        final_records: list[GovernedRecord] = []
        min_k_obs = 0
        min_l_obs = 0

        for qi_key, group in eq_groups.items():
            k_size = len(group)
            l_div = len({r.event_category for r in group})
            if enforce_k and (
                k_size < self.policy.k_anonymity_min_k or l_div < self.policy.l_diversity_min_l
            ):
                for rec in group:
                    rejected.append(
                        RejectedEvent(
                            event_id=rec.event_id,
                            tenant_id=rec.tenant_id,
                            reason_code="K_ANONYMITY_SUPPRESSED",
                            detail=f"QI={qi_key} has k={k_size} (min {self.policy.k_anonymity_min_k}), l={l_div} (min {self.policy.l_diversity_min_l})",
                        )
                    )
                continue
            min_k_obs = k_size if min_k_obs == 0 else min(min_k_obs, k_size)
            min_l_obs = l_div if min_l_obs == 0 else min(min_l_obs, l_div)
            for rec in group:
                final_records.append(rec.model_copy(update={"k_group_size": k_size}))

        return GovernanceBatchResult(
            governed_records=final_records,
            rejected_events=rejected,
            total_pii_redactions=total_redactions,
            k_anon_min_observed=min_k_obs,
            l_div_min_observed=min_l_obs,
            column_transforms=self.column_lineage_map(purpose),
        )

    def verify_zero_leak(
        self,
        records: list[dict[str, Any]] | list[GovernedRecord],
        purpose: PurposeScope,
    ) -> ZeroLeakAuditResult:
        """Post-commit red-team audit guaranteeing zero raw PII, no disallowed fields, and k-anonymity."""
        violations: list[str] = []
        qi_counts: Counter[tuple[str, str]] = Counter()

        for row in records:
            d = row.model_dump() if isinstance(row, GovernedRecord) else dict(row)
            ev_id = d.get("event_id", "unknown")

            # Verify dropped columns are strictly absent/None for ML/RAG/BI
            if purpose in {PurposeScope.ML_TRAINING, PurposeScope.AGENTIC_RAG, PurposeScope.ANALYTICS_BI}:
                for forbidden in ("swiss_ahv_token", "iban_masked", "email_masked"):
                    if d.get(forbidden) is not None:
                        violations.append(f"{ev_id}: forbidden field {forbidden} populated for {purpose.value}")
            if purpose == PurposeScope.ANALYTICS_BI and d.get("subject_token") is not None:
                violations.append(f"{ev_id}: subject_token populated for analytics_bi")

            # Scan all string fields for unredacted raw PII/secrets
            for col, val in d.items():
                if not isinstance(val, str) or not val:
                    continue
                if col == "email_masked" and val.startswith("***@"):
                    continue
                if col == "iban_masked" and "************" in val:
                    continue
                leaks = detect_residual_pii(val)
                if leaks:
                    violations.append(f"{ev_id}: residual PII {leaks} in column '{col}'")

            # Verify no adversarial injection survived into agentic_rag
            if purpose == PurposeScope.AGENTIC_RAG and ADVERSARIAL_INJECTION_RE.search(
                str(d.get("event_notes_clean") or "")
            ):
                violations.append(f"{ev_id}: adversarial injection pattern leaked into agentic_rag")

            qi_counts[(str(d.get("postal_prefix", "")), str(d.get("age_band", "")))] += 1

        min_k = min(qi_counts.values()) if qi_counts else 0
        if (
            records
            and purpose in {PurposeScope.ML_TRAINING, PurposeScope.AGENTIC_RAG, PurposeScope.ANALYTICS_BI}
            and min_k < self.policy.k_anonymity_min_k
        ):
            violations.append(
                f"k-anonymity breach: observed min_k={min_k} < policy min_k={self.policy.k_anonymity_min_k}"
            )

        return ZeroLeakAuditResult(
            passed=len(violations) == 0,
            records_scanned=len(records),
            violations=violations,
            min_k_verified=min_k,
        )
