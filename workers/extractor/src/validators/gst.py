from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from typing import Any

GSTIN_ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
GSTIN_RE = re.compile(r"^[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z]{1}[1-9A-Z]{1}Z[0-9A-Z]{1}$")
HSN_RE = re.compile(r"^(?:\d{4}|\d{6}|\d{8})$")
VALID_STATE_CODES = {f"{n:02d}" for n in range(1, 39)} | {"97"}
ZERO = Decimal("0")
CGST_SGST_TOLERANCE = Decimal("0.01")
TOTAL_TOLERANCE = Decimal("1.00")


def _to_decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return ZERO


def is_valid_gstin(gstin: str) -> bool:
    if not gstin or not GSTIN_RE.match(gstin):
        return False
    if gstin[:2] not in VALID_STATE_CODES:
        return False
    total = 0
    for i, ch in enumerate(gstin[:14]):
        val = GSTIN_ALPHABET.index(ch)
        prod = val * (1 if i % 2 == 0 else 2)
        total += (prod // 36) + (prod % 36)
    expected = GSTIN_ALPHABET[(36 - (total % 36)) % 36]
    return gstin[14] == expected


def validate_gst_invoice(invoice: dict[str, Any]) -> list[str]:
    """Deterministically validate a canonical GST_INVOICE payload.

    Returns a sorted list of violation codes without short-circuiting.
    """
    violations: list[str] = []

    supplier_gstin = str(invoice.get("supplier_gstin") or "").upper()
    buyer_gstin = str(invoice.get("buyer_gstin") or "").upper()
    if not (is_valid_gstin(supplier_gstin) and is_valid_gstin(buyer_gstin)):
        violations.append("ERR_GST_INVALID_GSTIN")

    taxable_value = _to_decimal(invoice.get("taxable_value", ZERO))
    cgst = _to_decimal(invoice.get("cgst", ZERO))
    sgst = _to_decimal(invoice.get("sgst", ZERO))
    igst = _to_decimal(invoice.get("igst", ZERO))
    cess = _to_decimal(invoice.get("cess", ZERO))
    grand_total = _to_decimal(invoice.get("grand_total", ZERO))

    if len(supplier_gstin) >= 2 and len(buyer_gstin) >= 2:
        if supplier_gstin[:2] == buyer_gstin[:2]:
            if igst != ZERO or abs(cgst - sgst) > CGST_SGST_TOLERANCE:
                violations.append("ERR_GST_TAX_MODE_MISMATCH")
        else:
            if cgst != ZERO or sgst != ZERO or igst <= ZERO:
                violations.append("ERR_GST_TAX_MODE_MISMATCH")

    computed_total = taxable_value + cgst + sgst + igst + cess
    if abs(computed_total - grand_total) > TOTAL_TOLERANCE:
        violations.append("ERR_GST_TOTAL_MISMATCH")

    line_items = invoice.get("line_items") or []
    if not line_items or any(
        not HSN_RE.match(str(item.get("hsn_sac") or "").strip())
        for item in line_items
    ):
        violations.append("ERR_GST_MISSING_HSN")

    return sorted(violations)
