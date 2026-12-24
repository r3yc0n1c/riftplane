from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, Protocol

from confluent_kafka import Consumer
from opentelemetry import trace
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from riftplane.v1 import events_pb2

from errors import PoisonPillError, TransientError
from tracing import extract_traceparent, inject_traceparent

BACKOFF_BASE_SECONDS: tuple[float, ...] = (0.2, 0.8, 3.2)

WORKER_PROCESSED = Counter(
    "riftplane_worker_processed_total",
    "Total messages processed by extractor worker",
    ["topic", "outcome"],
)
WORKER_DLQ = Counter(
    "riftplane_worker_dlq_total",
    "Total messages quarantined to DLQ",
    ["topic", "failure_class"],
)
WORKER_RETRIES = Counter(
    "riftplane_worker_retries_total",
    "Total transient retry attempts",
    ["topic"],
)
WORKER_DURATION = Histogram(
    "riftplane_worker_processing_duration_seconds",
    "Message processing duration in seconds",
    ["topic"],
)
WORKER_VALIDATION_OUTCOMES = Counter(
    "riftplane_worker_validation_outcomes_total",
    "Document business validation outcomes (never counted as SLO errors)",
    ["doc_type", "status"],
)


class KafkaMessageLike(Protocol):
    def value(self) -> bytes: ...
    def topic(self) -> str: ...
    def headers(self) -> list[tuple[str, bytes | str | None]] | None: ...


class ConsumerLike(Protocol):
    def commit(self, message: Any, asynchronous: bool = False) -> None: ...


class StoreLike(Protocol):
    def quarantine_document(self, **kwargs: Any) -> None: ...
    def upsert_extraction_result(self, **kwargs: Any) -> bool: ...


def parse_headers(raw_headers: list[tuple[str, bytes | str | None]] | None) -> dict[str, str]:
    parsed: dict[str, str] = {}
    if not raw_headers:
        return parsed
    for key, val in raw_headers:
        if val is None:
            continue
        parsed[key] = val.decode("utf-8", errors="replace") if isinstance(val, bytes) else str(val)
    return parsed


def process_message(
    msg: KafkaMessageLike,
    *,
    consumer: ConsumerLike,
    db: StoreLike,
    fetch_fn: Callable[[str, str], bytes],
    extract_fn: Callable[[bytes, events_pb2.DocumentIngestedEvent, dict[str, str]], dict[str, Any]],
    sleep_fn: Callable[[float], None] = time.sleep,
    rng_fn: Callable[[], float] = random.random,
) -> str:
    """Process one Kafka message with retry, quarantine, epoch fencing, and manual commit."""
    start = time.monotonic()
    topic = msg.topic()
    headers = parse_headers(msg.headers())

    event = events_pb2.DocumentIngestedEvent()
    event.ParseFromString(msg.value())

    traceparent = headers.get("traceparent") or event.traceparent
    try:
        attempt_epoch = int(headers.get("x-attempt-epoch", event.attempt_epoch or 1))
    except ValueError:
        attempt_epoch = event.attempt_epoch or 1

    max_retries = len(BACKOFF_BASE_SECONDS)
    attempt = 0
    tracer = trace.get_tracer("worker")
    parent_ctx = extract_traceparent(traceparent)

    try:
        with tracer.start_as_current_span("worker.process_document", context=parent_ctx):
            active_traceparent = inject_traceparent() or traceparent
            while True:
                try:
                    with tracer.start_as_current_span("minio.fetch"):
                        pdf_bytes = fetch_fn(event.s3_uri, event.sha256)
                    headers_with_trace = dict(headers)
                    if active_traceparent:
                        headers_with_trace["traceparent"] = active_traceparent
                    with tracer.start_as_current_span("pdf.extract"):
                        result = extract_fn(pdf_bytes, event, headers_with_trace)
                    if result.get("rerouted"):
                        consumer.commit(msg, asynchronous=False)
                        WORKER_PROCESSED.labels(topic=topic, outcome="rerouted").inc()
                        return "rerouted"
                    with tracer.start_as_current_span("domain.validate"):
                        violations = result.get("violation_codes", [])
                    with tracer.start_as_current_span("postgres.upsert_result"):
                        fenced = db.upsert_extraction_result(
                            doc_id=event.doc_id,
                            tenant_id=event.tenant_id,
                            attempt_epoch=attempt_epoch,
                            detected_type=result["detected_type"],
                            extracted_json=result["extracted_json"],
                            violation_codes=violations,
                            parser_version=result.get("parser_version", "v1"),
                            s3_uri=event.s3_uri,
                            traceparent=active_traceparent,
                        )
                    consumer.commit(msg, asynchronous=False)
                    outcome = "fenced" if fenced else "committed"
                    WORKER_PROCESSED.labels(topic=topic, outcome=outcome).inc()
                    if not fenced:
                        status = "NEEDS_REVIEW" if violations else "VALIDATED"
                        WORKER_VALIDATION_OUTCOMES.labels(
                            doc_type=result["detected_type"], status=status
                        ).inc()
                    return outcome
                except PoisonPillError as exc:
                    db.quarantine_document(
                        doc_id=event.doc_id,
                        tenant_id=event.tenant_id,
                        attempt_epoch=attempt_epoch,
                        failure_class="POISON_PILL",
                        error_code=exc.code,
                        error_reason=exc.message,
                        source_topic=topic,
                        s3_uri=event.s3_uri,
                        traceparent=active_traceparent,
                    )
                    consumer.commit(msg, asynchronous=False)
                    WORKER_DLQ.labels(topic=topic, failure_class="POISON_PILL").inc()
                    WORKER_PROCESSED.labels(topic=topic, outcome="quarantined").inc()
                    return "quarantined"
                except TransientError as exc:
                    if attempt >= max_retries:
                        db.quarantine_document(
                            doc_id=event.doc_id,
                            tenant_id=event.tenant_id,
                            attempt_epoch=attempt_epoch,
                            failure_class="TRANSIENT_EXHAUSTED",
                            error_code=exc.code,
                            error_reason=exc.message,
                            source_topic=topic,
                            s3_uri=event.s3_uri,
                            traceparent=active_traceparent,
                        )
                        consumer.commit(msg, asynchronous=False)
                        WORKER_DLQ.labels(topic=topic, failure_class="TRANSIENT_EXHAUSTED").inc()
                        WORKER_PROCESSED.labels(topic=topic, outcome="quarantined").inc()
                        return "quarantined"
                    delay = BACKOFF_BASE_SECONDS[attempt] * rng_fn()
                    WORKER_RETRIES.labels(topic=topic).inc()
                    attempt += 1
                    sleep_fn(delay)
    finally:
        WORKER_DURATION.labels(topic=topic).observe(time.monotonic() - start)


def create_kafka_consumer(
    *,
    brokers: str,
    group_id: str,
    topic: str,
    extra_config: dict[str, Any] | None = None,
) -> Consumer:
    conf: dict[str, Any] = {
        "bootstrap.servers": brokers,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    }
    if extra_config:
        conf.update(extra_config)
    consumer = Consumer(conf)
    consumer.subscribe([topic])
    return consumer


def start_metrics_server(port: int = 8081) -> HTTPServer:
    """Start lightweight /metrics and /healthz HTTP server in a daemon thread."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/healthz":
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.end_headers()
                self.wfile.write(b"ok\n")
            elif self.path == "/metrics":
                body = generate_latest()
                self.send_response(200)
                self.send_header("Content-Type", CONTENT_TYPE_LATEST)
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = HTTPServer(("0.0.0.0", port), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server
