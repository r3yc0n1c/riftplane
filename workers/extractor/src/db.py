from __future__ import annotations

import json
from typing import Any

import psycopg
from riftplane.v1 import events_pb2, ingest_pb2

from errors import TransientError

_DOC_TYPE_TO_PROTO = {
    "GST_INVOICE": ingest_pb2.DOC_TYPE_GST_INVOICE,
    "DISCOM_BILL": ingest_pb2.DOC_TYPE_DISCOM_BILL,
    "AUTO": ingest_pb2.DOC_TYPE_AUTO,
}


class PostgresStore:
    """Transactional Postgres store for quarantine and epoch-fenced extraction commits."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn

    def quarantine_document(
        self,
        *,
        doc_id: str,
        tenant_id: str,
        attempt_epoch: int,
        failure_class: str,
        error_code: str,
        error_reason: str,
        source_topic: str,
        s3_uri: str,
        traceparent: str,
    ) -> None:
        event = events_pb2.DocumentDLQEvent(
            doc_id=doc_id,
            tenant_id=tenant_id,
            error_code=error_code,
            error_message=error_reason,
            s3_uri=s3_uri,
            attempt_epoch=attempt_epoch,
            traceparent=traceparent,
        )
        try:
            with psycopg.connect(self._dsn) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO dlq_records
                            (doc_id, tenant_id, attempt_epoch, failure_class, error_reason, source_topic)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        (doc_id, tenant_id, attempt_epoch, failure_class, error_reason, source_topic),
                    )
                    cur.execute(
                        """
                        UPDATE documents
                        SET status = 'QUARANTINED', updated_at = now()
                        WHERE doc_id = %s AND attempt_epoch <= %s
                        """,
                        (doc_id, attempt_epoch),
                    )
                    cur.execute(
                        """
                        INSERT INTO outbox_events
                            (doc_id, topic, partition_key, payload, trace_context, attempt_epoch)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        (
                            doc_id,
                            "docs.dlq",
                            tenant_id,
                            event.SerializeToString(),
                            traceparent,
                            attempt_epoch,
                        ),
                    )
                conn.commit()
        except psycopg.OperationalError as exc:
            raise TransientError("PG_OPERATIONAL_ERROR", str(exc)) from exc

    def upsert_extraction_result(
        self,
        *,
        doc_id: str,
        tenant_id: str,
        attempt_epoch: int,
        detected_type: str,
        extracted_json: dict[str, Any],
        violation_codes: list[str],
        parser_version: str,
        s3_uri: str,
        traceparent: str,
    ) -> bool:
        """Upsert extraction result with monotonic epoch fencing.

        Returns True when the write was fenced (stale attempt_epoch), False when committed.
        """
        status = "NEEDS_REVIEW" if violation_codes else "VALIDATED"
        event = events_pb2.DocumentValidatedEvent(
            doc_id=doc_id,
            tenant_id=tenant_id,
            doc_type=_DOC_TYPE_TO_PROTO.get(detected_type, ingest_pb2.DOC_TYPE_AUTO),
            status=status,
            s3_uri=s3_uri,
            attempt_epoch=attempt_epoch,
            traceparent=traceparent,
        )
        try:
            with psycopg.connect(self._dsn) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO extraction_results
                            (doc_id, tenant_id, attempt_epoch, detected_type, extracted_json, violation_codes, parser_version)
                        VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s)
                        ON CONFLICT (doc_id) DO UPDATE
                        SET attempt_epoch = EXCLUDED.attempt_epoch,
                            extracted_json = EXCLUDED.extracted_json,
                            violation_codes = EXCLUDED.violation_codes,
                            parser_version = EXCLUDED.parser_version,
                            processed_at = now()
                        WHERE extraction_results.attempt_epoch <= EXCLUDED.attempt_epoch
                        RETURNING doc_id
                        """,
                        (
                            doc_id,
                            tenant_id,
                            attempt_epoch,
                            detected_type,
                            json.dumps(extracted_json),
                            violation_codes,
                            parser_version,
                        ),
                    )
                    if cur.fetchone() is None:
                        conn.rollback()
                        return True

                    cur.execute(
                        """
                        UPDATE documents
                        SET status = %s, attempt_epoch = %s, updated_at = now()
                        WHERE doc_id = %s AND attempt_epoch <= %s
                        """,
                        (status, attempt_epoch, doc_id, attempt_epoch),
                    )
                    cur.execute(
                        """
                        INSERT INTO outbox_events
                            (doc_id, topic, partition_key, payload, trace_context, attempt_epoch)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        (
                            doc_id,
                            "docs.validated",
                            tenant_id,
                            event.SerializeToString(),
                            traceparent,
                            attempt_epoch,
                        ),
                    )
                conn.commit()
                return False
        except psycopg.OperationalError as exc:
            raise TransientError("PG_OPERATIONAL_ERROR", str(exc)) from exc
