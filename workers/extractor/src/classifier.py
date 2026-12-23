from __future__ import annotations

import re

from riftplane.v1 import ingest_pb2

_GST_PATTERNS = (
    re.compile(r"\bGSTIN\b"),
    re.compile(r"\bCGST\b"),
    re.compile(r"\bSGST\b"),
    re.compile(r"\bIGST\b"),
    re.compile(r"\bTAX\s+INVOICE\b"),
)

_DISCOM_PATTERNS = (
    re.compile(r"\bBESCOM\b"),
    re.compile(r"\bMSEDCL\b"),
    re.compile(r"\bWBSEDCL\b"),
    re.compile(r"\bTATA\s+POWER\b"),
    re.compile(r"\bKWH\b"),
    re.compile(r"\bMETER\s+READING\b"),
)


def classify_document(text: str, doc_type: int = ingest_pb2.DOC_TYPE_AUTO) -> str:
    """Classify document as GST_INVOICE or DISCOM_BILL."""
    if doc_type == ingest_pb2.DOC_TYPE_GST_INVOICE:
        return "GST_INVOICE"
    if doc_type == ingest_pb2.DOC_TYPE_DISCOM_BILL:
        return "DISCOM_BILL"

    upper = text.upper()
    gst_score = sum(1 for pat in _GST_PATTERNS if pat.search(upper))
    discom_score = sum(1 for pat in _DISCOM_PATTERNS if pat.search(upper))
    if discom_score > gst_score:
        return "DISCOM_BILL"
    return "GST_INVOICE"
