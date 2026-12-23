from __future__ import annotations

import io
import re
import zlib
from typing import Any, Protocol

import pdfplumber
import pypdfium2 as pdfium
from riftplane.v1 import events_pb2

from classifier import classify_document
from errors import PoisonPillError

MIN_AVG_CHARS_PER_PAGE = 30
MAX_PDF_BYTES = 25 * 1024 * 1024
MAX_DECOMPRESSED_BYTES = 250 * 1024 * 1024
MAX_PAGES = 100
OCR_TOPIC = "docs.ingested.ocr"
_STREAM_RE = re.compile(rb"stream\r?\n(.*?)\r?\n?endstream", re.DOTALL)


class ProducerLike(Protocol):
    def produce(
        self,
        topic: str,
        value: bytes,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None: ...
    def flush(self, timeout: float = 10.0) -> int: ...


def _inspect_pdf_bytes(pdf_bytes: bytes) -> None:
    """Defensively validate PDF bytes before extraction."""
    if not pdf_bytes or not pdf_bytes.startswith(b"%PDF-"):
        raise PoisonPillError("invalid_pdf_header", "missing %PDF- header")
    if len(pdf_bytes) > MAX_PDF_BYTES:
        raise PoisonPillError(
            "decompression_bomb",
            f"pdf size {len(pdf_bytes)} exceeds limit {MAX_PDF_BYTES}",
        )
    if b"/Encrypt" in pdf_bytes:
        raise PoisonPillError("encrypted_pdf", "password-encrypted PDF rejected")
    if b"%%EOF" not in pdf_bytes[-1024:]:
        raise PoisonPillError("corrupt_pdf_structure", "missing %%EOF trailer")

    total_decompressed = 0
    for match in _STREAM_RE.finditer(pdf_bytes):
        raw = match.group(1)
        remaining = MAX_DECOMPRESSED_BYTES - total_decompressed
        try:
            decomp = zlib.decompressobj()
            out = decomp.decompress(raw, max_length=remaining + 1)
            total_decompressed += len(out)
            if total_decompressed > MAX_DECOMPRESSED_BYTES:
                raise PoisonPillError(
                    "decompression_bomb",
                    f"decompressed stream bytes exceed limit {MAX_DECOMPRESSED_BYTES}",
                )
        except zlib.error:
            continue


def _extract_pages(pdf_bytes: bytes) -> list[dict[str, Any]]:
    try:
        doc = pdfium.PdfDocument(pdf_bytes)
    except pdfium.PdfiumError as exc:
        raise PoisonPillError("corrupt_pdf", f"pypdfium2 failed to open PDF: {exc}") from exc

    try:
        page_count = len(doc)
        if page_count == 0:
            raise PoisonPillError("empty_pdf", "PDF has 0 pages")
        if page_count > MAX_PAGES:
            raise PoisonPillError(
                "page_limit_exceeded",
                f"page count {page_count} exceeds limit {MAX_PAGES}",
            )

        texts: list[str] = []
        for idx in range(page_count):
            page = doc[idx]
            try:
                textpage = page.get_textpage()
                try:
                    texts.append(textpage.get_text_bounded() or "")
                finally:
                    textpage.close()
            finally:
                page.close()
    finally:
        doc.close()

    tables_by_page: list[list[list[list[str | None]]]] = [[] for _ in texts]
    try:
        with pdfplumber.open(io.BytesIO(pdf_bytes)) as plumbed:
            for idx, page in enumerate(plumbed.pages):
                if idx < len(tables_by_page):
                    tables_by_page[idx] = page.extract_tables() or []
    except Exception as exc:
        raise PoisonPillError("corrupt_pdf", f"pdfplumber failed to parse PDF: {exc}") from exc

    return [
        {"page": idx + 1, "text": text, "tables": tables_by_page[idx]}
        for idx, text in enumerate(texts)
    ]


def extract_fast_pdf(
    pdf_bytes: bytes,
    event: events_pb2.DocumentIngestedEvent,
    headers: dict[str, str],
    *,
    producer: ProducerLike | None = None,
    lane: str = "fast",
) -> dict[str, Any]:
    """Extract text/tables from a PDF on the fast lane, with single-hop OCR reroute."""
    _inspect_pdf_bytes(pdf_bytes)
    pages = _extract_pages(pdf_bytes)

    full_text = "\n".join(p["text"] for p in pages)
    total_non_ws = sum(len("".join(p["text"].split())) for p in pages)
    avg_chars_per_page = total_non_ws / len(pages)

    if lane == "fast" and avg_chars_per_page < MIN_AVG_CHARS_PER_PAGE:
        if headers.get("x-rerouted-from-fast") == "true":
            raise PoisonPillError(
                "unreadable_pdf_after_reroute",
                f"avg_chars_per_page={avg_chars_per_page:.1f} < {MIN_AVG_CHARS_PER_PAGE}",
            )
        if producer is not None:
            epoch = str(headers.get("x-attempt-epoch", event.attempt_epoch or 1))
            traceparent = str(headers.get("traceparent") or event.traceparent)
            producer.produce(
                OCR_TOPIC,
                value=event.SerializeToString(),
                headers=[
                    ("x-rerouted-from-fast", b"true"),
                    ("x-attempt-epoch", epoch.encode("utf-8")),
                    ("traceparent", traceparent.encode("utf-8")),
                ],
            )
            producer.flush()
        return {
            "rerouted": True,
            "target_topic": OCR_TOPIC,
            "avg_chars_per_page": avg_chars_per_page,
            "detected_type": "",
            "extracted_json": {"text": full_text, "pages": pages},
            "parser_version": "fast-v1",
        }

    detected_type = classify_document(full_text, event.doc_type)
    return {
        "detected_type": detected_type,
        "avg_chars_per_page": avg_chars_per_page,
        "extracted_json": {"text": full_text, "pages": pages},
        "parser_version": "fast-v1",
    }
