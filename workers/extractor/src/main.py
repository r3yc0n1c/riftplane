from __future__ import annotations

import logging
import os
import signal
import sys
from typing import Any

from confluent_kafka import Producer
from minio import Minio
from riftplane.v1 import events_pb2

from consumer import create_kafka_consumer, process_message, start_metrics_server
from db import PostgresStore
from ocr_extractor import extract_ocr_pdf
from parsers.discom_bill import parse_discom_bill
from parsers.gst_invoice import parse_gst_invoice
from storage import fetch_and_verify
from text_extractor import ProducerLike, extract_fast_pdf
from tracing import init_tracing
from validators.discom import validate_discom_bill
from validators.gst import validate_gst_invoice

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("riftplane.worker")

LANE_TOPICS = {
    "fast": "docs.ingested.fast",
    "ocr": "docs.ingested.ocr",
}


def resolve_lane_topic(lane: str) -> tuple[str, str]:
    normalized = lane.strip().lower()
    if normalized not in LANE_TOPICS:
        raise ValueError(f"unsupported WORKER_LANE={lane!r}; expected 'fast' or 'ocr'")
    return normalized, LANE_TOPICS[normalized]


def build_extract_fn(
    lane: str,
    *,
    producer: ProducerLike | None = None,
) -> Any:
    """Return an extract_fn that runs extraction, parsing, and validation end-to-end."""

    def _extract(
        pdf_bytes: bytes,
        event: events_pb2.DocumentIngestedEvent,
        headers: dict[str, str],
    ) -> dict[str, Any]:
        if lane == "fast":
            raw = extract_fast_pdf(pdf_bytes, event, headers, producer=producer, lane="fast")
            if raw.get("rerouted"):
                return raw
        else:
            raw = extract_ocr_pdf(pdf_bytes, event, headers)

        detected_type = raw["detected_type"]
        text = raw["extracted_json"]["text"]
        if detected_type == "DISCOM_BILL":
            parsed = parse_discom_bill(text)
            violations = validate_discom_bill(parsed)
        else:
            parsed = parse_gst_invoice(text, ocr_mode=(lane == "ocr"))
            violations = validate_gst_invoice(parsed)

        return {
            "detected_type": detected_type,
            "extracted_json": parsed,
            "violation_codes": violations,
            "parser_version": f"{raw['parser_version']}-parsed",
        }

    return _extract


def main() -> int:
    lane, topic = resolve_lane_topic(os.environ.get("WORKER_LANE", "fast"))
    brokers = os.environ.get("REDPANDA_BROKERS", "redpanda:9092")
    group_id = os.environ.get("KAFKA_GROUP_ID", f"riftplane-worker-{lane}")
    postgres_dsn = os.environ["POSTGRES_DSN"]
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "minio:9000")
    minio_access_key = os.environ.get("MINIO_ACCESS_KEY", "riftplane")
    minio_secret_key = os.environ.get("MINIO_SECRET_KEY", "riftplane123")
    minio_secure = os.environ.get("MINIO_SECURE", "false").lower() == "true"
    metrics_port = int(os.environ.get("METRICS_PORT", "8081"))

    start_metrics_server(port=metrics_port)
    shutdown_tracing = init_tracing(f"worker-{lane}")
    log.info("starting worker lane=%s topic=%s group=%s metrics_port=%d", lane, topic, group_id, metrics_port)

    consumer = create_kafka_consumer(brokers=brokers, group_id=group_id, topic=topic)
    producer = Producer({"bootstrap.servers": brokers, "acks": "all"}) if lane == "fast" else None
    minio_client = Minio(
        endpoint=minio_endpoint,
        access_key=minio_access_key,
        secret_key=minio_secret_key,
        secure=minio_secure,
    )
    store = PostgresStore(dsn=postgres_dsn)
    extract_fn = build_extract_fn(lane, producer=producer)

    stopping = False

    def _handle_stop(_signum: int, _frame: Any) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    try:
        while not stopping:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                log.warning("kafka poll error: %s", msg.error())
                continue
            outcome = process_message(
                msg,
                consumer=consumer,
                db=store,
                fetch_fn=lambda uri, sha: fetch_and_verify(minio_client, uri, sha),
                extract_fn=extract_fn,
            )
            log.info("processed topic=%s outcome=%s", topic, outcome)
    finally:
        consumer.close()
        if producer is not None:
            producer.flush(timeout=5.0)
        shutdown_tracing()
    return 0


if __name__ == "__main__":
    sys.exit(main())
