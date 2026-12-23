from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path
from typing import Any

import pytest
from riftplane.v1 import events_pb2, ingest_pb2

from consumer import process_message
from errors import PoisonPillError

SYNTHGEN_DIR = Path(__file__).resolve().parents[3] / "tools" / "synthgen"


def _make_event(
    pdf_bytes: bytes,
    *,
    doc_type: int = ingest_pb2.DOC_TYPE_AUTO,
    attempt_epoch: int = 1,
) -> events_pb2.DocumentIngestedEvent:
    return events_pb2.DocumentIngestedEvent(
        doc_id="11111111-1111-1111-1111-111111111111",
        tenant_id="tenant-a",
        doc_type=doc_type,
        s3_uri="s3://riftplane-raw/tenant-a/2026-12/doc.pdf",
        sha256=hashlib.sha256(pdf_bytes).hexdigest(),
        attempt_epoch=attempt_epoch,
        assigned_lane="fast",
        traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    )


class _FakeProducer:
    def __init__(self) -> None:
        self.produced: list[dict[str, Any]] = []
        self.flushed = 0

    def produce(
        self,
        topic: str,
        value: bytes,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        self.produced.append({"topic": topic, "value": value, "headers": headers or []})

    def flush(self, timeout: float = 10.0) -> int:
        self.flushed += 1
        return 0


class _FakeMsg:
    def __init__(
        self,
        event: events_pb2.DocumentIngestedEvent,
        *,
        topic: str = "docs.ingested.fast",
        headers: list[tuple[str, bytes | str | None]] | None = None,
    ) -> None:
        self._value = event.SerializeToString()
        self._topic = topic
        self._headers = headers or []

    def value(self) -> bytes:
        return self._value

    def topic(self) -> str:
        return self._topic

    def headers(self) -> list[tuple[str, bytes | str | None]] | None:
        return self._headers


class _FakeConsumer:
    def __init__(self) -> None:
        self.commits = 0

    def commit(self, message: Any, asynchronous: bool = False) -> None:
        self.commits += 1


class _FakeDB:
    def __init__(self) -> None:
        self.upserts: list[dict[str, Any]] = []
        self.quarantines: list[dict[str, Any]] = []

    def upsert_extraction_result(self, **kwargs: Any) -> bool:
        self.upserts.append(kwargs)
        return False

    def quarantine_document(self, **kwargs: Any) -> None:
        self.quarantines.append(kwargs)


@pytest.fixture(scope="module")
def synth_pdfs(tmp_path_factory: pytest.TempPathFactory) -> dict[str, bytes]:
    out = tmp_path_factory.mktemp("synth_rp303")
    script = (
        "import random; from pathlib import Path; "
        "from synthgen.generator import ("
        "build_gst_ground_truth, render_gst_pdf, "
        "build_discom_ground_truth, render_discom_pdf, "
        "rasterize_to_image_only_pdf, "
        "encrypt_pdf, corrupt_xref_pdf"
        "); "
        f"out = Path({str(out)!r}); rng = random.Random(42); "
        "gst = render_gst_pdf(build_gst_ground_truth(rng, idx=0, intrastate=True)); "
        "discom = render_discom_pdf(build_discom_ground_truth(rng, idx=0, discom_code='BESCOM')); "
        "scanned = rasterize_to_image_only_pdf(discom, rng); "
        "(out/'gst.pdf').write_bytes(gst); "
        "(out/'discom.pdf').write_bytes(discom); "
        "(out/'scanned.pdf').write_bytes(scanned); "
        "(out/'encrypted.pdf').write_bytes(encrypt_pdf(gst, 'secret')); "
        "(out/'corrupt_xref.pdf').write_bytes(corrupt_xref_pdf(gst)); "
    )
    subprocess.run(
        ["uv", "run", "--directory", str(SYNTHGEN_DIR), "python", "-c", script],
        check=True,
    )
    return {
        "gst": (out / "gst.pdf").read_bytes(),
        "discom": (out / "discom.pdf").read_bytes(),
        "scanned": (out / "scanned.pdf").read_bytes(),
        "encrypted": (out / "encrypted.pdf").read_bytes(),
        "corrupt_xref": (out / "corrupt_xref.pdf").read_bytes(),
    }


def test_digital_gst_invoice_extracts_and_classifies(synth_pdfs: dict[str, bytes]) -> None:
    from text_extractor import extract_fast_pdf

    pdf_bytes = synth_pdfs["gst"]
    event = _make_event(pdf_bytes, doc_type=ingest_pb2.DOC_TYPE_AUTO)

    result = extract_fast_pdf(pdf_bytes, event, {})

    assert result["detected_type"] == "GST_INVOICE"
    assert result["avg_chars_per_page"] >= 30
    assert "TAX INVOICE" in result["extracted_json"]["text"].upper()
    assert len(result["extracted_json"]["pages"]) >= 1


def test_digital_discom_bill_extracts_and_classifies(synth_pdfs: dict[str, bytes]) -> None:
    from text_extractor import extract_fast_pdf

    pdf_bytes = synth_pdfs["discom"]
    event = _make_event(pdf_bytes, doc_type=ingest_pb2.DOC_TYPE_AUTO)

    result = extract_fast_pdf(pdf_bytes, event, {})

    assert result["detected_type"] == "DISCOM_BILL"
    assert result["avg_chars_per_page"] >= 30
    assert "BESCOM" in result["extracted_json"]["text"].upper()


def test_scanned_pdf_reroutes_once_to_ocr_and_commits_fast_offset(
    synth_pdfs: dict[str, bytes],
) -> None:
    from text_extractor import extract_fast_pdf

    pdf_bytes = synth_pdfs["scanned"]
    event = _make_event(pdf_bytes, doc_type=ingest_pb2.DOC_TYPE_AUTO, attempt_epoch=2)
    producer = _FakeProducer()
    consumer = _FakeConsumer()
    db = _FakeDB()
    msg = _FakeMsg(
        event,
        topic="docs.ingested.fast",
        headers=[
            ("x-attempt-epoch", b"2"),
            ("traceparent", event.traceparent.encode("utf-8")),
        ],
    )

    outcome = process_message(
        msg,
        consumer=consumer,
        db=db,
        fetch_fn=lambda _uri, _sha: pdf_bytes,
        extract_fn=lambda data, ev, hdrs: extract_fast_pdf(
            data, ev, hdrs, producer=producer, lane="fast"
        ),
    )

    assert outcome == "rerouted"
    assert consumer.commits == 1
    assert db.upserts == []
    assert db.quarantines == []
    assert producer.flushed == 1
    assert len(producer.produced) == 1
    pub = producer.produced[0]
    assert pub["topic"] == "docs.ingested.ocr"
    hdrs = dict(pub["headers"])
    assert hdrs["x-rerouted-from-fast"] == b"true"
    assert hdrs["x-attempt-epoch"] == b"2"
    assert hdrs["traceparent"] == event.traceparent.encode("utf-8")


def test_rerouted_unreadable_pdf_raises_poison_pill(synth_pdfs: dict[str, bytes]) -> None:
    from text_extractor import extract_fast_pdf

    pdf_bytes = synth_pdfs["scanned"]
    event = _make_event(pdf_bytes, doc_type=ingest_pb2.DOC_TYPE_AUTO)

    with pytest.raises(PoisonPillError) as exc_info:
        extract_fast_pdf(
            pdf_bytes,
            event,
            {"x-rerouted-from-fast": "true"},
            producer=_FakeProducer(),
            lane="fast",
        )

    assert exc_info.value.code == "unreadable_pdf_after_reroute"


@pytest.mark.parametrize("kind", ["encrypted", "corrupt_xref"])
def test_encrypted_and_corrupt_xref_raise_poison_pill(
    synth_pdfs: dict[str, bytes], kind: str
) -> None:
    from text_extractor import extract_fast_pdf

    pdf_bytes = synth_pdfs[kind]
    event = _make_event(pdf_bytes, doc_type=ingest_pb2.DOC_TYPE_AUTO)

    with pytest.raises(PoisonPillError):
        extract_fast_pdf(pdf_bytes, event, {})


def test_zlib_decompression_bomb_raises_poison_pill() -> None:
    import zlib

    from text_extractor import _inspect_pdf_bytes

    # > 250 MiB of zeros compresses to ~250 KiB -> use 260 MiB in a single chunked zlib stream.
    compressor = zlib.compressobj(level=9)
    compressed_parts = []
    chunk = b"\x00" * (1024 * 1024)
    for _ in range(255):
        compressed_parts.append(compressor.compress(chunk))
    compressed_parts.append(compressor.flush())
    compressed = b"".join(compressed_parts)
    # Sanity check: tiny compressed payload expanding > 250 MiB.
    assert len(compressed) < 512 * 1024

    bomb_pdf = (
        b"%PDF-1.4\n1 0 obj\n<< /Filter /FlateDecode /Length "
        + str(len(compressed)).encode("ascii")
        + b" >>\nstream\n"
        + compressed
        + b"\nendstream\nendobj\n%%EOF\n"
    )

    with pytest.raises(PoisonPillError) as exc_info:
        _inspect_pdf_bytes(bomb_pdf)

    assert exc_info.value.code == "decompression_bomb"
