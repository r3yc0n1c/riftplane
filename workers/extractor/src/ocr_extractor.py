from __future__ import annotations

from typing import Any

import pypdfium2 as pdfium
import pytesseract
from PIL import Image, ImageOps
from riftplane.v1 import events_pb2

from classifier import classify_document
from errors import PoisonPillError
from text_extractor import _inspect_pdf_bytes

OCR_DPI = 300
MAX_OCR_PAGES = 20
BINARIZE_THRESHOLD = 160
TESSERACT_CONFIG = "--psm 6"


def _preprocess_image(img: Image.Image) -> Image.Image:
    """Convert rasterized page to high-contrast grayscale image for Tesseract."""
    gray = img.convert("L")
    return ImageOps.autocontrast(gray)


def extract_ocr_pdf(
    pdf_bytes: bytes,
    event: events_pb2.DocumentIngestedEvent,
    headers: dict[str, str] | None = None,
    *,
    dpi: int = OCR_DPI,
    max_pages: int = MAX_OCR_PAGES,
) -> dict[str, Any]:
    """Rasterize and OCR a scanned PDF on the slow lane."""
    _inspect_pdf_bytes(pdf_bytes)

    try:
        doc = pdfium.PdfDocument(pdf_bytes)
    except pdfium.PdfiumError as exc:
        raise PoisonPillError("corrupt_pdf", f"pypdfium2 failed to open PDF: {exc}") from exc

    scale = dpi / 72.0
    pages: list[dict[str, Any]] = []
    try:
        page_count = len(doc)
        if page_count == 0:
            raise PoisonPillError("empty_pdf", "PDF has 0 pages")
        if page_count > max_pages:
            raise PoisonPillError(
                "page_limit_exceeded",
                f"OCR page count {page_count} exceeds limit {max_pages}",
            )

        for idx in range(page_count):
            page = doc[idx]
            try:
                bitmap = page.render(scale=scale)
                try:
                    pil_img = bitmap.to_pil()
                    processed = _preprocess_image(pil_img)
                    text = pytesseract.image_to_string(processed, config=TESSERACT_CONFIG) or ""
                    pages.append({"page": idx + 1, "text": text, "tables": []})
                finally:
                    bitmap.close()
            finally:
                page.close()
    finally:
        doc.close()

    full_text = "\n".join(p["text"] for p in pages)
    detected_type = classify_document(full_text, event.doc_type)
    return {
        "detected_type": detected_type,
        "extracted_json": {"text": full_text, "pages": pages},
        "parser_version": "ocr-v1",
    }
