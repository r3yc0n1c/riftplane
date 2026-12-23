from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from typing import Any

ZERO = Decimal("0")
UNIT_TOLERANCE = Decimal("1.0")
TOTAL_TOLERANCE = Decimal("1.00")

_CONSUMER_ID_PATTERNS: dict[str, re.Pattern[str]] = {
    "BESCOM": re.compile(r"^(?:\d{10}|(?=.*\d)[A-Za-z0-9/-]{6,20})$"),
    "MSEDCL": re.compile(r"^\d{12}$"),
    "WBSEDCL": re.compile(r"^\d{9}$"),
    "TATA_POWER": re.compile(r"^\d{10,12}$"),
}


def _to_decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return ZERO


def validate_discom_bill(bill: dict[str, Any]) -> list[str]:
    """Deterministically validate a canonical DISCOM_BILL payload.

    Returns a sorted list of violation codes without short-circuiting.
    """
    violations: list[str] = []

    discom_code = str(bill.get("discom_code") or "").upper()
    consumer_id = str(bill.get("consumer_id") or "").strip()
    pattern = _CONSUMER_ID_PATTERNS.get(discom_code)
    if not consumer_id or pattern is None or not pattern.match(consumer_id):
        violations.append("ERR_DISCOM_MISSING_CONSUMER_NO")

    opening = _to_decimal(bill.get("opening_reading", ZERO))
    closing = _to_decimal(bill.get("closing_reading", ZERO))
    mf = _to_decimal(bill.get("multiplying_factor", ZERO))
    billed_units = _to_decimal(bill.get("billed_units", ZERO))
    if abs(((closing - opening) * mf) - billed_units) > UNIT_TOLERANCE:
        violations.append("ERR_DISCOM_UNIT_MISMATCH")

    energy = _to_decimal(bill.get("energy_charge", ZERO))
    fixed = _to_decimal(bill.get("fixed_charge", ZERO))
    duty = _to_decimal(bill.get("electricity_duty", ZERO))
    fppca = _to_decimal(bill.get("fppca", ZERO))
    adjustments = _to_decimal(bill.get("adjustments", ZERO))
    net_payable = _to_decimal(bill.get("net_payable", ZERO))
    if abs((energy + fixed + duty + fppca + adjustments) - net_payable) > TOTAL_TOLERANCE:
        violations.append("ERR_DISCOM_TOTAL_MISMATCH")

    return sorted(violations)
