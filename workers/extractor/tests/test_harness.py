from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

from riftplane.v1 import events_pb2, ingest_pb2

from consumer import process_message
from errors import PoisonPillError, TransientError


@dataclass
class FakeMessage:
    payload: bytes
    topic_name: str = "docs.ingested.fast"
    msg_headers: list[tuple[str, bytes | str | None]] = field(default_factory=list)

    def value(self) -> bytes:
        return self.payload

    def topic(self) -> str:
        return self.topic_name

    def headers(self) -> list[tuple[str, bytes | str | None]]:
        return self.msg_headers


class FakeConsumer:
    def __init__(self) -> None:
        self.committed: list[FakeMessage] = []

    def commit(self, message: FakeMessage, asynchronous: bool = False) -> None:
        self.committed.append(message)


class FakeDB:
    def __init__(self) -> None:
        self.quarantined: list[dict[str, Any]] = []
        self.upserted: list[dict[str, Any]] = []
        self.fenced_return: bool = False

    def quarantine_document(self, **kwargs: Any) -> None:
        self.quarantined.append(kwargs)

    def upsert_extraction_result(self, **kwargs: Any) -> bool:
        self.upserted.append(kwargs)
        return self.fenced_return


def _make_event(doc_id: str = "11111111-1111-1111-1111-111111111111", sha256: str | None = None) -> bytes:
    event = events_pb2.DocumentIngestedEvent(
        doc_id=doc_id,
        tenant_id="tenant-a",
        doc_type=ingest_pb2.DOC_TYPE_GST_INVOICE,
        s3_uri="s3://riftplane-raw/tenant-a/2026-12/doc.pdf",
        sha256=sha256 or hashlib.sha256(b"%PDF-1.4 ok").hexdigest(),
        attempt_epoch=1,
        assigned_lane="fast",
        traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    )
    return event.SerializeToString()


def test_poison_pill_zero_retries_quarantines_and_commits() -> None:
    msg = FakeMessage(
        payload=_make_event(),
        msg_headers=[
            ("traceparent", b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
            ("x-attempt-epoch", b"2"),
            ("x-rerouted-from-fast", b"false"),
        ],
    )
    consumer = FakeConsumer()
    db = FakeDB()
    sleeps: list[float] = []
    calls = 0

    def fetch(s3_uri: str, expected_sha256: str) -> bytes:
        nonlocal calls
        calls += 1
        raise PoisonPillError("CORRUPT_PDF", "broken xref")

    def extract(pdf_bytes: bytes, event: Any, headers: dict[str, str]) -> dict[str, Any]:
        raise AssertionError("extract should not be called on PoisonPillError")

    outcome = process_message(
        msg,
        consumer=consumer,
        db=db,
        fetch_fn=fetch,
        extract_fn=extract,
        sleep_fn=sleeps.append,
        rng_fn=lambda: 1.0,
    )

    assert outcome == "quarantined"
    assert calls == 1
    assert sleeps == []
    assert len(db.quarantined) == 1
    q = db.quarantined[0]
    assert q["failure_class"] == "POISON_PILL"
    assert q["error_code"] == "CORRUPT_PDF"
    assert q["attempt_epoch"] == 2
    assert q["source_topic"] == "docs.ingested.fast"
    assert q["traceparent"] == "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    assert consumer.committed == [msg]


def test_transient_error_recovers_on_second_attempt() -> None:
    msg = FakeMessage(payload=_make_event())
    consumer = FakeConsumer()
    db = FakeDB()
    sleeps: list[float] = []
    calls = 0

    def fetch(s3_uri: str, expected_sha256: str) -> bytes:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TransientError("MINIO_503", "service unavailable")
        return b"%PDF-1.4 ok"

    def extract(pdf_bytes: bytes, event: Any, headers: dict[str, str]) -> dict[str, Any]:
        return {
            "detected_type": "GST_INVOICE",
            "extracted_json": {"grand_total": 100.0},
            "violation_codes": [],
            "parser_version": "v1",
        }

    outcome = process_message(
        msg,
        consumer=consumer,
        db=db,
        fetch_fn=fetch,
        extract_fn=extract,
        sleep_fn=sleeps.append,
        rng_fn=lambda: 0.5,
    )

    assert outcome == "committed"
    assert calls == 2
    assert len(sleeps) == 1
    assert 0.0 <= sleeps[0] <= 0.2
    assert sleeps[0] == 0.1
    assert len(db.upserted) == 1
    assert db.quarantined == []
    assert consumer.committed == [msg]


def test_transient_error_exhaustion_quarantines_after_three_retries() -> None:
    msg = FakeMessage(payload=_make_event())
    consumer = FakeConsumer()
    db = FakeDB()
    sleeps: list[float] = []
    calls = 0

    def fetch(s3_uri: str, expected_sha256: str) -> bytes:
        nonlocal calls
        calls += 1
        raise TransientError("MINIO_TIMEOUT", "timed out")

    outcome = process_message(
        msg,
        consumer=consumer,
        db=db,
        fetch_fn=fetch,
        extract_fn=lambda *_: {},
        sleep_fn=sleeps.append,
        rng_fn=lambda: 1.0,
    )

    assert outcome == "quarantined"
    assert calls == 4
    assert sleeps == [0.2, 0.8, 3.2]
    assert len(db.quarantined) == 1
    assert db.quarantined[0]["failure_class"] == "TRANSIENT_EXHAUSTED"
    assert consumer.committed == [msg]


def test_fetch_and_verify_sha256_mismatch_raises_poison_pill() -> None:
    import pytest
    from storage import fetch_and_verify

    class FakeResp:
        def read(self) -> bytes:
            return b"%PDF-1.4 actual"

        def close(self) -> None:
            pass

        def release_conn(self) -> None:
            pass

    class FakeMinio:
        def get_object(self, bucket: str, key: str) -> FakeResp:
            assert bucket == "riftplane-raw"
            assert key == "tenant-a/2026-12/doc.pdf"
            return FakeResp()

    with pytest.raises(PoisonPillError) as exc_info:
        fetch_and_verify(
            FakeMinio(),  # type: ignore[arg-type]
            "s3://riftplane-raw/tenant-a/2026-12/doc.pdf",
            "0" * 64,
        )
    assert exc_info.value.code == "SHA256_MISMATCH"


def _apply_migrations(dsn: str) -> None:
    from pathlib import Path
    import psycopg

    repo_root = Path(__file__).resolve().parents[3]
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            for name in ("001_init.sql", "002_indexes.sql"):
                sql = (repo_root / "migrations" / name).read_text()
                up_sql = sql.split("-- +goose Down")[0]
                up_sql = up_sql.replace("-- +goose Up", "")
                up_sql = up_sql.replace("-- +goose StatementBegin", "")
                up_sql = up_sql.replace("-- +goose StatementEnd", "")
                cur.execute(up_sql)
        conn.commit()


def test_postgres_epoch_fencing_and_atomic_commit() -> None:
    import os
    import subprocess
    import time
    import uuid
    import psycopg
    import pytest
    from db import PostgresStore

    dsn = os.environ.get("TEST_DATABASE_URL")
    container_name = None
    if not dsn:
        container_name = f"riftplane-pg-test-{uuid.uuid4().hex[:8]}"
        res = subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "--name",
                container_name,
                "-e",
                "POSTGRES_PASSWORD=test",
                "-e",
                "POSTGRES_DB=riftplane",
                "-p",
                "0:5432",
                "postgres:16-alpine",
            ],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            pytest.skip(f"no postgres available: {res.stderr.strip()}")
        port_res = subprocess.run(
            ["docker", "port", container_name, "5432"],
            capture_output=True,
            text=True,
            check=True,
        )
        host_port = port_res.stdout.strip().splitlines()[0].rsplit(":", 1)[1]
        dsn = f"postgresql://postgres:test@127.0.0.1:{host_port}/riftplane"
        for _ in range(30):
            try:
                with psycopg.connect(dsn) as conn:
                    conn.execute("SELECT 1")
                break
            except psycopg.OperationalError:
                time.sleep(0.2)
        else:
            subprocess.run(["docker", "stop", container_name], capture_output=True)
            pytest.fail("postgres container did not become ready")

    try:
        _apply_migrations(dsn)
        store = PostgresStore(dsn)
        doc_id = str(uuid.uuid4())
        tenant_id = "tenant-pg"
        s3_uri = "s3://riftplane-raw/tenant-pg/doc.pdf"
        traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

        with psycopg.connect(dsn) as conn:
            conn.execute(
                """
                INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status, attempt_epoch)
                VALUES (%s, %s, %s, 'GST_INVOICE', %s, %s, 'INGESTED', 2)
                """,
                (doc_id, tenant_id, "idem-1", "a" * 64, s3_uri),
            )
            conn.commit()

        # Valid epoch-2 commit
        fenced = store.upsert_extraction_result(
            doc_id=doc_id,
            tenant_id=tenant_id,
            attempt_epoch=2,
            detected_type="GST_INVOICE",
            extracted_json={"grand_total": 118.0},
            violation_codes=[],
            parser_version="v1",
            s3_uri=s3_uri,
            traceparent=traceparent,
        )
        assert fenced is False

        # Stale epoch-1 write must be fenced and insert 0 outbox events
        fenced_stale = store.upsert_extraction_result(
            doc_id=doc_id,
            tenant_id=tenant_id,
            attempt_epoch=1,
            detected_type="GST_INVOICE",
            extracted_json={"grand_total": 999.0},
            violation_codes=["ERR_GST_TOTAL_MISMATCH"],
            parser_version="v1",
            s3_uri=s3_uri,
            traceparent=traceparent,
        )
        assert fenced_stale is True

        with psycopg.connect(dsn) as conn:
            status, epoch = conn.execute(
                "SELECT status, attempt_epoch FROM documents WHERE doc_id = %s",
                (doc_id,),
            ).fetchone()
            assert status == "VALIDATED"
            assert epoch == 2

            res_epoch, res_json = conn.execute(
                "SELECT attempt_epoch, extracted_json FROM extraction_results WHERE doc_id = %s",
                (doc_id,),
            ).fetchone()
            assert res_epoch == 2
            assert res_json == {"grand_total": 118.0}

            outbox_count = conn.execute(
                "SELECT count(*) FROM outbox_events WHERE doc_id = %s AND topic = 'docs.validated'",
                (doc_id,),
            ).fetchone()[0]
            assert outbox_count == 1
    finally:
        if container_name:
            subprocess.run(["docker", "stop", container_name], capture_output=True)
