from __future__ import annotations

import hashlib
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from riftplane.v1 import events_pb2, ingest_pb2

from consumer import process_message
from errors import PoisonPillError
from main import build_extract_fn, resolve_lane_topic
from ocr_extractor import extract_ocr_pdf

SYNTHGEN_DIR = Path(__file__).resolve().parents[3] / "tools" / "synthgen"


def _make_event(
    pdf_bytes: bytes,
    *,
    doc_type: int = ingest_pb2.DOC_TYPE_AUTO,
    lane: str = "fast",
) -> events_pb2.DocumentIngestedEvent:
    return events_pb2.DocumentIngestedEvent(
        doc_id="22222222-2222-2222-2222-222222222222",
        tenant_id="tenant-test",
        doc_type=doc_type,
        s3_uri="s3://riftplane-raw/tenant-test/2026-12/doc.pdf",
        sha256=hashlib.sha256(pdf_bytes).hexdigest(),
        attempt_epoch=1,
        assigned_lane=lane,
        traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    )


class _FakeMsg:
    def __init__(self, event: events_pb2.DocumentIngestedEvent, topic: str) -> None:
        self._value = event.SerializeToString()
        self._topic = topic

    def value(self) -> bytes:
        return self._value

    def topic(self) -> str:
        return self._topic

    def headers(self) -> list[tuple[str, bytes | str | None]] | None:
        return [("x-attempt-epoch", b"1")]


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
    out = tmp_path_factory.mktemp("synth_rp306")
    script = (
        "import random; from pathlib import Path; "
        "from synthgen.generator import ("
        "build_gst_ground_truth, render_gst_pdf, "
        "build_discom_ground_truth, render_discom_pdf, "
        "rasterize_to_image_only_pdf, encrypt_pdf"
        "); "
        f"out = Path({str(out)!r}); rng = random.Random(42); "
        "gst_ok = render_gst_pdf(build_gst_ground_truth(rng, idx=0, intrastate=True)); "
        "gst_bad = render_gst_pdf(build_gst_ground_truth(rng, idx=1, intrastate=True, violation='ERR_GST_TOTAL_MISMATCH')); "
        "discom_ok = render_discom_pdf(build_discom_ground_truth(rng, idx=0, discom_code='BESCOM')); "
        "scanned = rasterize_to_image_only_pdf(discom_ok, rng); "
        "(out/'gst_ok.pdf').write_bytes(gst_ok); "
        "(out/'gst_bad.pdf').write_bytes(gst_bad); "
        "(out/'discom_ok.pdf').write_bytes(discom_ok); "
        "(out/'scanned.pdf').write_bytes(scanned); "
        "(out/'encrypted.pdf').write_bytes(encrypt_pdf(gst_ok, 'secret')); "
    )
    subprocess.run(
        ["uv", "run", "--directory", str(SYNTHGEN_DIR), "python", "-c", script],
        check=True,
    )
    return {
        "gst_ok": (out / "gst_ok.pdf").read_bytes(),
        "gst_bad": (out / "gst_bad.pdf").read_bytes(),
        "discom_ok": (out / "discom_ok.pdf").read_bytes(),
        "scanned": (out / "scanned.pdf").read_bytes(),
        "encrypted": (out / "encrypted.pdf").read_bytes(),
    }


def test_resolve_lane_topic() -> None:
    assert resolve_lane_topic("fast") == ("fast", "docs.ingested.fast")
    assert resolve_lane_topic("ocr") == ("ocr", "docs.ingested.ocr")
    with pytest.raises(ValueError):
        resolve_lane_topic("unknown")


def test_ocr_extractor_respects_page_cap(synth_pdfs: dict[str, bytes]) -> None:
    pdf_bytes = synth_pdfs["scanned"]
    event = _make_event(pdf_bytes, lane="ocr")
    with pytest.raises(PoisonPillError) as exc_info:
        extract_ocr_pdf(pdf_bytes, event, {}, max_pages=0)
    assert exc_info.value.code == "page_limit_exceeded"


def test_consumer_end_to_end_valid_gst(synth_pdfs: dict[str, bytes]) -> None:
    pdf_bytes = synth_pdfs["gst_ok"]
    consumer, db = _FakeConsumer(), _FakeDB()
    outcome = process_message(
        _FakeMsg(_make_event(pdf_bytes), "docs.ingested.fast"),
        consumer=consumer,
        db=db,
        fetch_fn=lambda _u, _s: pdf_bytes,
        extract_fn=build_extract_fn("fast"),
    )
    assert outcome == "committed"
    assert consumer.commits == 1
    assert len(db.upserts) == 1
    assert db.upserts[0]["detected_type"] == "GST_INVOICE"
    assert db.upserts[0]["violation_codes"] == []


def test_consumer_end_to_end_invalid_gst_needs_review(synth_pdfs: dict[str, bytes]) -> None:
    pdf_bytes = synth_pdfs["gst_bad"]
    consumer, db = _FakeConsumer(), _FakeDB()
    outcome = process_message(
        _FakeMsg(_make_event(pdf_bytes), "docs.ingested.fast"),
        consumer=consumer,
        db=db,
        fetch_fn=lambda _u, _s: pdf_bytes,
        extract_fn=build_extract_fn("fast"),
    )
    assert outcome == "committed"
    assert len(db.upserts) == 1
    assert db.upserts[0]["detected_type"] == "GST_INVOICE"
    assert "ERR_GST_TOTAL_MISMATCH" in db.upserts[0]["violation_codes"]


def test_consumer_end_to_end_valid_discom(synth_pdfs: dict[str, bytes]) -> None:
    pdf_bytes = synth_pdfs["discom_ok"]
    consumer, db = _FakeConsumer(), _FakeDB()
    outcome = process_message(
        _FakeMsg(_make_event(pdf_bytes), "docs.ingested.fast"),
        consumer=consumer,
        db=db,
        fetch_fn=lambda _u, _s: pdf_bytes,
        extract_fn=build_extract_fn("fast"),
    )
    assert outcome == "committed"
    assert len(db.upserts) == 1
    assert db.upserts[0]["detected_type"] == "DISCOM_BILL"
    assert db.upserts[0]["violation_codes"] == []


def test_consumer_end_to_end_scanned_ocr_discom(synth_pdfs: dict[str, bytes]) -> None:
    pdf_bytes = synth_pdfs["scanned"]
    consumer, db = _FakeConsumer(), _FakeDB()
    sample_ocr = (
        "BESCOM\n"
        "Account ID: 1234567890\n"
        "Bill Number: BES-202611-88912\n"
        "Meter Number: MTR-KA-99210\n"
        "Opening Reading: 14200.0\n"
        "Closing Reading: 14650.0\n"
        "Multiplying Factor: 1.0\n"
        "Billed Units: 450.0 kWh\n"
        "Energy Charge: 3150.00\n"
        "Fixed Charge: 440.00\n"
        "Electricity Duty: 283.50\n"
        "FPPCA: 112.50\n"
        "Adjustments: 0.00\n"
        "Net Payable: 3986.00\n"
    )
    with patch("ocr_extractor.pytesseract.image_to_string", return_value=sample_ocr):
        outcome = process_message(
            _FakeMsg(_make_event(pdf_bytes, lane="ocr"), "docs.ingested.ocr"),
            consumer=consumer,
            db=db,
            fetch_fn=lambda _u, _s: pdf_bytes,
            extract_fn=build_extract_fn("ocr"),
        )
    assert outcome == "committed"
    assert len(db.upserts) == 1
    assert db.upserts[0]["detected_type"] == "DISCOM_BILL"
    assert db.upserts[0]["violation_codes"] == []


def test_consumer_end_to_end_poison_pill(synth_pdfs: dict[str, bytes]) -> None:
    pdf_bytes = synth_pdfs["encrypted"]
    consumer, db = _FakeConsumer(), _FakeDB()
    outcome = process_message(
        _FakeMsg(_make_event(pdf_bytes), "docs.ingested.fast"),
        consumer=consumer,
        db=db,
        fetch_fn=lambda _u, _s: pdf_bytes,
        extract_fn=build_extract_fn("fast"),
    )
    assert outcome == "quarantined"
    assert consumer.commits == 1
    assert db.upserts == []
    assert len(db.quarantines) == 1
    assert db.quarantines[0]["failure_class"] == "POISON_PILL"
