"""OpenTelemetry SDK tracing & metrics instrumentation with JSONL audit export."""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.trace import Status, StatusCode


class JsonlSpanExporter(SpanExporter):
    """Exports OpenTelemetry ReadableSpans to append-only JSONL + in-memory ring for CI verification."""

    def __init__(self, output_path: Path) -> None:
        self.output_path = output_path
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self.recorded_spans: list[dict[str, Any]] = []

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        with self.output_path.open("a", encoding="utf-8") as fh:
            for sp in spans:
                ctx = sp.get_span_context()
                duration_ms = (
                    (sp.end_time - sp.start_time) / 1_000_000.0
                    if sp.end_time is not None and sp.start_time is not None
                    else 0.0
                )
                row = {
                    "trace_id": f"{ctx.trace_id:032x}",
                    "span_id": f"{ctx.span_id:016x}",
                    "parent_span_id": f"{sp.parent.span_id:016x}" if sp.parent else None,
                    "name": sp.name,
                    "status": sp.status.status_code.name,
                    "duration_ms": round(duration_ms, 3),
                    "attributes": dict(sp.attributes or {}),
                }
                self.recorded_spans.append(row)
                fh.write(json.dumps(row, separators=(",", ":")) + "\n")
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        return None


class TelemetryRuntime:
    """Scoped OpenTelemetry TracerProvider emitting structured spans for every pipeline stage."""

    def __init__(self, root_dir: str | Path, service_name: str = "lakehouse-governance-plane") -> None:
        self.root = Path(root_dir)
        self.spans_path = self.root / "telemetry" / "otel_spans.jsonl"
        self.exporter = JsonlSpanExporter(self.spans_path)
        resource = Resource.create({"service.name": service_name, "service.version": "0.1.0"})
        self.provider = TracerProvider(resource=resource)
        self.provider.add_span_processor(SimpleSpanProcessor(self.exporter))
        self.tracer = self.provider.get_tracer(service_name)

    @contextmanager
    def span(self, name: str, attributes: dict[str, Any] | None = None) -> Iterator[trace.Span]:
        with self.tracer.start_as_current_span(name) as sp:
            if attributes:
                for k, v in attributes.items():
                    if v is not None:
                        sp.set_attribute(k, v)
            try:
                yield sp
                sp.set_status(Status(StatusCode.OK))
            except Exception as exc:
                sp.record_exception(exc)
                sp.set_status(Status(StatusCode.ERROR, str(exc)))
                raise

    def span_count(self) -> int:
        return len(self.exporter.recorded_spans)

    def reset_memory_counter(self) -> None:
        self.exporter.recorded_spans.clear()

    def shutdown(self) -> None:
        self.provider.shutdown()
