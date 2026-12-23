from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

TWO_DP = Decimal("0.01")
ONE_DP = Decimal("0.1")

_DISCOM_DETECT: tuple[tuple[str, str], ...] = (
    ("BESCOM", r"\bBESCOM\b|Bangalore Electricity Supply"),
    ("MSEDCL", r"\bMSEDCL\b|Maharashtra State Electricity"),
    ("WBSEDCL", r"\bWBSEDCL\b|West Bengal State Electricity"),
    ("TATA_POWER", r"\bTATA\s*POWER\b|Tata Power Company"),
)

_CONSUMER_LABELS = r"(?:Account\s*ID|RR\s*No|Consumer\s*No|Consumer\s*ID|CA\s*No)"
_FPPCA_LABELS = r"(?:FPPCA|FAC|MVCA)"
_ADJ_LABELS = r"(?:Rebate\s*/\s*Arrears|Wheeling\s*/\s*Arrears|Govt\s*Subsidy\s*/\s*Rebate|Regulatory\s*Asset\s*Charge|Adjustments?|Wheeling(?:\s+Charge)?|Rebate|Arrears)"


def _dec(value: str | None, quantum: Decimal = TWO_DP) -> Decimal:
    if not value:
        return Decimal("0").quantize(quantum)
    cleaned = value.replace(",", "").strip()
    try:
        return Decimal(cleaned).quantize(quantum, rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return Decimal("0").quantize(quantum)


def _match(pattern: str, text: str) -> str:
    m = re.search(pattern, text, flags=re.IGNORECASE | re.MULTILINE)
    return m.group(1).strip() if m else ""


def _detect_discom(text: str) -> str:
    for code, pattern in _DISCOM_DETECT:
        if re.search(pattern, text, flags=re.IGNORECASE):
            return code
    return ""


def parse_discom_bill(
    text: str,
    tables: list[list[list[str | None]]] | None = None,
) -> dict[str, Any]:
    """Parse extracted DISCOM bill text/tables into canonical v1 JSON using Decimal."""
    del tables
    period = re.search(
        r"^Billing\s+Period:\s*(\d{4}-\d{2}-\d{2})\s+to\s+(\d{4}-\d{2}-\d{2})",
        text,
        flags=re.IGNORECASE | re.MULTILINE,
    )
    opening_reading = _dec(_match(r"^Opening\s+Reading:\s*([0-9.,-]+)", text), ONE_DP)
    closing_reading = _dec(_match(r"^Closing\s+Reading:\s*([0-9.,-]+)", text), ONE_DP)
    multiplying_factor = _dec(_match(r"^Multiplying\s+Factor:\s*([0-9.,-]+)", text), ONE_DP)
    billed_units = _dec(_match(r"^Billed\s+Units:\s*([0-9.,-]+)", text), ONE_DP)

    energy_charge = _dec(_match(r"^Energy\s+Charge:\s*([0-9.,-]+)", text), TWO_DP)
    fixed_charge = _dec(_match(r"^Fixed\s+Charge:\s*([0-9.,-]+)", text), TWO_DP)
    electricity_duty = _dec(_match(r"^Electricity\s+Duty:\s*([0-9.,-]+)", text), TWO_DP)
    fppca = _dec(_match(rf"^{_FPPCA_LABELS}:\s*([0-9.,-]+)", text), TWO_DP)
    adjustments = _dec(_match(rf"^{_ADJ_LABELS}:\s*([0-9.,-]+)", text), TWO_DP)
    net_payable = _dec(_match(r"^Net\s+Payable:\s*([0-9.,-]+)", text), TWO_DP)

    return {
        "schema_version": "1.0",
        "discom_code": _detect_discom(text),
        "consumer_id": _match(rf"^{_CONSUMER_LABELS}:\s*(\S+)", text),
        "bill_number": _match(r"^Bill\s+Number:\s*(.+)$", text),
        "billing_period_start": period.group(1) if period else "",
        "billing_period_end": period.group(2) if period else "",
        "due_date": _match(r"^Due\s+Date:\s*(.+)$", text),
        "meter_number": _match(r"^Meter\s+Number:\s*(.+)$", text),
        "opening_reading": f"{opening_reading:.1f}",
        "closing_reading": f"{closing_reading:.1f}",
        "multiplying_factor": f"{multiplying_factor:.1f}",
        "billed_units": f"{billed_units:.1f}",
        "energy_charge": f"{energy_charge:.2f}",
        "fixed_charge": f"{fixed_charge:.2f}",
        "electricity_duty": f"{electricity_duty:.2f}",
        "fppca": f"{fppca:.2f}",
        "adjustments": f"{adjustments:.2f}",
        "net_payable": f"{net_payable:.2f}",
    }
