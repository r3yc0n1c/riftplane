from __future__ import annotations

import os
from collections.abc import Callable

from opentelemetry import context, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import extract, inject
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor


def init_tracing(service_name: str) -> Callable[[], None]:
    """Initialize OTel TracerProvider exporting OTLP/HTTP to OTEL_EXPORTER_OTLP_ENDPOINT.

    Returns a no-op shutdown callable when OTEL_EXPORTER_OTLP_ENDPOINT is unset.
    """
    endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip()
    if not endpoint:
        return lambda: None

    if not endpoint.endswith("/v1/traces"):
        endpoint = endpoint.rstrip("/") + "/v1/traces"

    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)
    exporter = OTLPSpanExporter(endpoint=endpoint)
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return provider.shutdown


def extract_traceparent(traceparent: str | None) -> context.Context:
    """Extract a W3C traceparent string into an OpenTelemetry Context."""
    if not traceparent:
        return context.get_current()
    return extract({"traceparent": traceparent})


def inject_traceparent() -> str:
    """Inject the current active span context into a W3C traceparent string."""
    carrier: dict[str, str] = {}
    inject(carrier)
    return carrier.get("traceparent", "")
