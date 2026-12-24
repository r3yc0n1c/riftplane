from __future__ import annotations

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from tracing import extract_traceparent, inject_traceparent, init_tracing


def test_extract_traceparent_attaches_same_trace_id() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    tracer = provider.get_tracer("worker")

    upstream_trace_id_hex = "4bf92f3577b34da6a3ce929d0e0e4736"
    upstream_span_id_hex = "00f067aa0ba902b7"
    traceparent = f"00-{upstream_trace_id_hex}-{upstream_span_id_hex}-01"

    parent_ctx = extract_traceparent(traceparent)
    with tracer.start_as_current_span("worker.process_document", context=parent_ctx) as span:
        child_tp = inject_traceparent()
        got_trace_id = format(span.get_span_context().trace_id, "032x")

    assert got_trace_id == upstream_trace_id_hex
    assert upstream_trace_id_hex in child_tp
    assert child_tp != traceparent

    spans = exporter.get_finished_spans()
    assert len(spans) == 1
    assert spans[0].name == "worker.process_document"
    assert format(spans[0].context.trace_id, "032x") == upstream_trace_id_hex


def test_init_tracing_noop_when_unset(monkeypatch) -> None:
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    shutdown = init_tracing("worker-test")
    shutdown()
