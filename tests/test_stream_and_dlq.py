"""Tests for partitioned WAL streaming, crash recovery, idempotent dedup, watermarks & DLQ."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from governance_plane.models import PurposeScope, TelemetryEvent
from governance_plane.stream import KafkaTransportConfig, PartitionedEventLog


def _evt(event_id: str, tenant: str = "ch-zurich-wealth", minutes_offset: int = 0) -> TelemetryEvent:
    base = datetime(2026, 9, 15, 10, 0, 0, tzinfo=UTC) + timedelta(minutes=minutes_offset)
    return TelemetryEvent(
        event_id=event_id,
        event_time=base,
        tenant_id=tenant,
        domain="finance_ops",
        event_category="settlement",
        subject_id=f"SUBJ-{event_id}",
        swiss_ahv="756.1234.5678.90",
        iban="CH9300762011623852957",
        email="user@example-ch.invalid",
        postal_code="8001",
        age_years=42,
        amount_chf=500.0,
        risk_score=0.2,
        anomaly_flag=False,
        event_notes="Clean synthetic note",
        consent_status="GRANTED",
        allowed_purposes=[PurposeScope.ML_TRAINING],
        consent_expires_at=base + timedelta(days=30),
    )


def test_deterministic_partitioning_and_crash_safe_offsets(tmp_path: Path) -> None:
    log = PartitionedEventLog(tmp_path / "stream", num_partitions=4)
    p1 = log.route_partition("ch-zurich-wealth")
    p2 = log.route_partition("ch-zurich-wealth")
    assert p1 == p2
    assert 0 <= p1 < 4

    log.produce_events([_evt("evt-1"), _evt("evt-2"), _evt("evt-3")])

    # Poll WITHOUT committing offsets (simulating worker crash before Iceberg commit)
    batch1 = log.poll_and_validate("cg-test", max_records=10)
    assert len(batch1.valid_events) == 3

    # Re-polling replays the uncommitted offsets cleanly (no false dedup skip)
    batch2 = log.poll_and_validate("cg-test", max_records=10)
    assert len(batch2.valid_events) == 3
    assert batch2.duplicates_skipped == 0

    # Now commit offsets + dedup state + watermarks — subsequent poll sees 0 new events
    log.commit_offsets(
        "cg-test",
        batch2.pending_offsets,
        committed_event_ids=batch2.pending_event_ids,
        watermarks=batch2.pending_watermarks,
    )
    batch3 = log.poll_and_validate("cg-test", max_records=10)
    assert len(batch3.valid_events) == 0


def test_idempotent_dedup_dlq_and_watermark_late_routing(tmp_path: Path) -> None:
    log = PartitionedEventLog(tmp_path / "stream", num_partitions=2)

    # Produce initial events at t=10:00 and t=10:30 + malformed JSON + schema-invalid JSON
    log.produce_events([_evt("evt-1", minutes_offset=0), _evt("evt-2", minutes_offset=30)])
    log.produce_raw("ch-zurich-wealth", "{bad-json")
    log.produce_raw("ch-zurich-wealth", '{"event_id": "broken-schema", "age_years": 999}')

    b1 = log.poll_and_validate("cg-test", max_records=20, allowed_lateness_seconds=600)
    assert len(b1.valid_events) == 2
    assert len(b1.dlq_records) == 2
    assert len(log.read_dlq()) == 2
    log.commit_offsets(
        "cg-test",
        b1.pending_offsets,
        committed_event_ids=b1.pending_event_ids,
        watermarks=b1.pending_watermarks,
    )

    # Produce duplicate of evt-1 + a very late event (50 min behind watermark at 10:30)
    log.produce_events([_evt("evt-1", minutes_offset=30), _evt("evt-late", minutes_offset=-20)])
    b2 = log.poll_and_validate("cg-test", max_records=20, allowed_lateness_seconds=600)
    assert b2.duplicates_skipped == 1
    assert len(b2.late_events) == 1
    assert len(b2.valid_events) == 0


def test_kafka_transport_config_contract() -> None:
    cfg = KafkaTransportConfig()
    assert cfg.input_topic == "telemetry.raw.v1"
    assert cfg.dlq_topic == "telemetry.dlq.v1"
    assert cfg.enable_idempotence is True
    assert cfg.isolation_level == "read_committed"
