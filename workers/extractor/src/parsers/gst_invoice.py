from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

TWO_DP = Decimal("0.01")


def _dec(value: str | None) -> Decimal:
    if not value:
        return Decimal("0.00")
    cleaned = value.replace(",", "").strip()
    try:
        return Decimal(cleaned).quantize(TWO_DP, rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return Decimal("0.00")


def _match(pattern: str, text: str) -> str:
    m = re.search(pattern, text, flags=re.IGNORECASE | re.MULTILINE)
    return m.group(1).strip() if m else ""


def parse_gst_invoice(
    text: str,
    tables: list[list[list[str | None]]] | None = None,
) -> dict[str, Any]:
    """Parse extracted GST invoice text/tables into canonical v1 JSON using Decimal."""
    del tables
    line_items: list[dict[str, Any]] = []
    for m in re.finditer(
        r"^Item:\s*(.+?)\s*\|\s*HSN/SAC:\s*([^|]*)\|\s*Qty:\s*(\d+)\s*\|\s*Rate:\s*([0-9.,]+)",
        text,
        flags=re.IGNORECASE | re.MULTILINE,
    ):
        qty = int(m.group(3))
        unit_price = _dec(m.group(4))
        item_taxable = (unit_price * qty).quantize(TWO_DP, rounding=ROUND_HALF_UP)
        line_items.append(
            {
                "description": m.group(1).strip(),
                "hsn_sac": m.group(2).strip(),
                "quantity": qty,
                "unit_price": f"{unit_price:.2f}",
                "taxable_value": f"{item_taxable:.2f}",
            }
        )

    taxable_value = _dec(_match(r"^Taxable Value:\s*([0-9.,-]+)", text))
    cgst = _dec(_match(r"^CGST:\s*([0-9.,-]+)", text))
    sgst = _dec(_match(r"^SGST:\s*([0-9.,-]+)", text))
    igst = _dec(_match(r"^IGST:\s*([0-9.,-]+)", text))
    cess = _dec(_match(r"^Cess:\s*([0-9.,-]+)", text))
    grand_total = _dec(_match(r"^Grand Total:\s*([0-9.,-]+)", text))

    return {
        "schema_version": "1.0",
        "invoice_number": _match(r"^Invoice Number:\s*(.+)$", text),
        "invoice_date": _match(r"^Invoice Date:\s*(.+)$", text),
        "supplier_name": _match(r"^Supplier:\s*(.+)$", text),
        "supplier_gstin": _match(r"^Supplier GSTIN:\s*(\S+)", text).upper(),
        "buyer_name": _match(r"^Buyer:\s*(.+)$", text),
        "buyer_gstin": _match(r"^Buyer GSTIN:\s*(\S+)", text).upper(),
        "place_of_supply_state_code": _match(r"^Place of Supply:\s*(\d{2})", text),
        "line_items": line_items,
        "taxable_value": f"{taxable_value:.2f}",
        "cgst": f"{cgst:.2f}",
        "sgst": f"{sgst:.2f}",
        "igst": f"{igst:.2f}",
        "cess": f"{cess:.2f}",
        "grand_total": f"{grand_total:.2f}",
    }
