"""Deterministic synthetic PDF corpus generator for RiftPlane (RP-301)."""

from __future__ import annotations

import io
import json
import random
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

import pypdfium2 as pdfium
from PIL import Image
from pypdf import PdfReader, PdfWriter
from reportlab.lib.pagesizes import A4
from reportlab.pdfgen import canvas

GSTIN_ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
VALID_STATE_CODES = ("07", "19", "24", "27", "29", "33", "36")
HSN_CODES = ("8536", "853649", "85364900", "998314", "84713010", "392690")

SUPPLIERS = (
    "Acme Components Pvt Ltd",
    "Bharat Precision Works",
    "Deccan Industrial Systems",
    "Kaveri Switchgear LLP",
)
BUYERS = (
    "Rift Logistics LLP",
    "Sahyadri Manufacturing Ltd",
    "Hooghly Engineering Co",
    "Narmada Energy Solutions",
)

DISCOM_LAYOUTS: dict[str, dict[str, Any]] = {
    "BESCOM": {
        "title": "Bangalore Electricity Supply Company (BESCOM)",
        "consumer_label": "Account ID",
        "consumer_len": 10,
        "fppca_label": "FPPCA",
        "adj_label": "Rebate / Arrears",
        "prefix": "BES",
        "meter_state": "KA",
    },
    "MSEDCL": {
        "title": "Maharashtra State Electricity Distribution Co. Ltd. (MSEDCL)",
        "consumer_label": "Consumer No",
        "consumer_len": 12,
        "fppca_label": "FAC",
        "adj_label": "Wheeling / Arrears",
        "prefix": "MSE",
        "meter_state": "MH",
    },
    "WBSEDCL": {
        "title": "West Bengal State Electricity Distribution Co. Ltd. (WBSEDCL)",
        "consumer_label": "Consumer ID",
        "consumer_len": 9,
        "fppca_label": "MVCA",
        "adj_label": "Govt Subsidy / Rebate",
        "prefix": "WBS",
        "meter_state": "WB",
    },
    "TATA_POWER": {
        "title": "The Tata Power Company Limited",
        "consumer_label": "CA No",
        "consumer_len": 11,
        "fppca_label": "FAC",
        "adj_label": "Regulatory Asset Charge",
        "prefix": "TPW",
        "meter_state": "MH",
    },
}

DISCOM_CODES = tuple(DISCOM_LAYOUTS.keys())
TWO_DP = Decimal("0.01")
ONE_DP = Decimal("0.1")


def _q2(value: Decimal) -> Decimal:
    return value.quantize(TWO_DP, rounding=ROUND_HALF_UP)


def _q1(value: Decimal) -> Decimal:
    return value.quantize(ONE_DP, rounding=ROUND_HALF_UP)


def gstin_check_char(prefix14: str) -> str:
    total = 0
    for i, ch in enumerate(prefix14):
        val = GSTIN_ALPHABET.index(ch)
        prod = val * (1 if i % 2 == 0 else 2)
        total += (prod // 36) + (prod % 36)
    return GSTIN_ALPHABET[(36 - (total % 36)) % 36]


def make_gstin(rng: random.Random, state_code: str) -> str:
    letters = "".join(rng.choices(GSTIN_ALPHABET[10:], k=5))
    digits = "".join(rng.choices(GSTIN_ALPHABET[:10], k=4))
    suffix_letter = rng.choice(GSTIN_ALPHABET[10:])
    entity = rng.choice(GSTIN_ALPHABET[1:])
    prefix14 = f"{state_code}{letters}{digits}{suffix_letter}{entity}Z"
    return prefix14 + gstin_check_char(prefix14)


def corrupt_gstin(gstin: str) -> str:
    bad_idx = (GSTIN_ALPHABET.index(gstin[14]) + 1) % 36
    return gstin[:14] + GSTIN_ALPHABET[bad_idx]


def build_gst_ground_truth(
    rng: random.Random,
    idx: int,
    intrastate: bool,
    violation: str | None = None,
) -> dict[str, Any]:
    supplier_state = rng.choice(VALID_STATE_CODES)
    if intrastate:
        buyer_state = supplier_state
    else:
        other_states = [s for s in VALID_STATE_CODES if s != supplier_state]
        buyer_state = rng.choice(other_states)

    supplier_gstin = make_gstin(rng, supplier_state)
    buyer_gstin = make_gstin(rng, buyer_state)
    if violation == "ERR_GST_INVALID_GSTIN":
        supplier_gstin = corrupt_gstin(supplier_gstin)

    qty = rng.randint(1, 25)
    unit_price = _q2(Decimal(rng.randint(500, 5000)))
    taxable = _q2(unit_price * qty)
    hsn = "" if violation == "ERR_GST_MISSING_HSN" else rng.choice(HSN_CODES)

    if intrastate:
        cgst = _q2(taxable * Decimal("0.09"))
        sgst = cgst
        igst = Decimal("0.00")
    else:
        cgst = Decimal("0.00")
        sgst = Decimal("0.00")
        igst = _q2(taxable * Decimal("0.18"))

    cess = Decimal("0.00")
    if violation == "ERR_GST_TAX_MODE_MISMATCH":
        if intrastate:
            igst = _q2(taxable * Decimal("0.18"))
            cgst = Decimal("0.00")
            sgst = Decimal("0.00")
        else:
            cgst = _q2(taxable * Decimal("0.09"))
            sgst = cgst
            igst = Decimal("0.00")

    grand_total = _q2(taxable + cgst + sgst + igst + cess)
    if violation == "ERR_GST_TOTAL_MISMATCH":
        grand_total = _q2(grand_total + Decimal("25.50"))

    return {
        "schema_version": "1.0",
        "invoice_number": f"INV-2026-{idx:05d}",
        "invoice_date": f"2026-11-{(idx % 28) + 1:02d}",
        "supplier_name": rng.choice(SUPPLIERS),
        "supplier_gstin": supplier_gstin,
        "buyer_name": rng.choice(BUYERS),
        "buyer_gstin": buyer_gstin,
        "place_of_supply_state_code": buyer_state,
        "line_items": [
            {
                "description": "Industrial Relay Module",
                "hsn_sac": hsn,
                "quantity": qty,
                "unit_price": f"{unit_price:.2f}",
                "taxable_value": f"{taxable:.2f}",
            }
        ],
        "taxable_value": f"{taxable:.2f}",
        "cgst": f"{cgst:.2f}",
        "sgst": f"{sgst:.2f}",
        "igst": f"{igst:.2f}",
        "cess": f"{cess:.2f}",
        "grand_total": f"{grand_total:.2f}",
    }


def build_discom_ground_truth(
    rng: random.Random,
    idx: int,
    discom_code: str,
    violation: str | None = None,
) -> dict[str, Any]:
    layout = DISCOM_LAYOUTS[discom_code]
    consumer_id = "".join(rng.choices(GSTIN_ALPHABET[:10], k=layout["consumer_len"]))
    if violation == "ERR_DISCOM_MISSING_CONSUMER_NO":
        consumer_id = ""

    opening = _q1(Decimal(rng.randint(1000, 25000)))
    delta = _q1(Decimal(rng.randint(150, 900)))
    closing = _q1(opening + delta)
    mf = _q1(rng.choice((Decimal("1.0"), Decimal("2.0"), Decimal("10.0"))))
    billed_units = _q1(delta * mf)
    if violation == "ERR_DISCOM_UNIT_MISMATCH":
        billed_units = _q1(billed_units + Decimal("15.0"))

    energy_charge = _q2(billed_units * Decimal("7.00"))
    fixed_charge = _q2(Decimal(rng.choice((250, 440, 600))))
    electricity_duty = _q2(energy_charge * Decimal("0.09"))
    fppca = _q2(billed_units * Decimal("0.25"))
    adjustments = _q2(Decimal(rng.choice((0, -25, 50))))
    net_payable = _q2(energy_charge + fixed_charge + electricity_duty + fppca + adjustments)
    if violation == "ERR_DISCOM_TOTAL_MISMATCH":
        net_payable = _q2(net_payable + Decimal("12.00"))

    return {
        "schema_version": "1.0",
        "discom_code": discom_code,
        "consumer_id": consumer_id,
        "bill_number": f"{layout['prefix']}-202611-{idx:05d}",
        "billing_period_start": "2026-10-01",
        "billing_period_end": "2026-10-31",
        "due_date": "2026-11-15",
        "meter_number": f"MTR-{layout['meter_state']}-{10000 + idx}",
        "opening_reading": f"{opening:.1f}",
        "closing_reading": f"{closing:.1f}",
        "multiplying_factor": f"{mf:.1f}",
        "billed_units": f"{billed_units:.1f}",
        "energy_charge": f"{energy_charge:.2f}",
        "fixed_charge": f"{fixed_charge:.2f}",
        "electricity_duty": f"{electricity_duty:.2f}",
        "fppca": f"{fppca:.2f}",
        "adjustments": f"{adjustments:.2f}",
        "net_payable": f"{net_payable:.2f}",
    }


def _render_lines_pdf(title: str, lines: list[str]) -> bytes:
    buf = io.BytesIO()
    c = canvas.Canvas(buf, pagesize=A4)
    c.setFont("Helvetica-Bold", 14)
    c.drawString(48, 790, title)
    c.setFont("Helvetica", 10)
    y = 760
    for line in lines:
        c.drawString(48, y, line)
        y -= 18
    c.showPage()
    c.save()
    return buf.getvalue()


def render_gst_pdf(gt: dict[str, Any]) -> bytes:
    item = gt["line_items"][0]
    lines = [
        f"Invoice Number: {gt['invoice_number']}",
        f"Invoice Date: {gt['invoice_date']}",
        f"Supplier: {gt['supplier_name']}",
        f"Supplier GSTIN: {gt['supplier_gstin']}",
        f"Buyer: {gt['buyer_name']}",
        f"Buyer GSTIN: {gt['buyer_gstin']}",
        f"Place of Supply: {gt['place_of_supply_state_code']}",
        f"Item: {item['description']} | HSN/SAC: {item['hsn_sac']} | Qty: {item['quantity']} | Rate: {item['unit_price']}",
        f"Taxable Value: {gt['taxable_value']}",
        f"CGST: {gt['cgst']}",
        f"SGST: {gt['sgst']}",
        f"IGST: {gt['igst']}",
        f"Cess: {gt['cess']}",
        f"Grand Total: {gt['grand_total']}",
    ]
    return _render_lines_pdf("TAX INVOICE (GST B2B)", lines)


def render_discom_pdf(gt: dict[str, Any]) -> bytes:
    layout = DISCOM_LAYOUTS[gt["discom_code"]]
    lines = [
        f"{layout['consumer_label']}: {gt['consumer_id']}",
        f"Bill Number: {gt['bill_number']}",
        f"Billing Period: {gt['billing_period_start']} to {gt['billing_period_end']}",
        f"Due Date: {gt['due_date']}",
        f"Meter Number: {gt['meter_number']}",
        f"Opening Reading: {gt['opening_reading']}",
        f"Closing Reading: {gt['closing_reading']}",
        f"Multiplying Factor: {gt['multiplying_factor']}",
        f"Billed Units: {gt['billed_units']}",
        f"Energy Charge: {gt['energy_charge']}",
        f"Fixed Charge: {gt['fixed_charge']}",
        f"Electricity Duty: {gt['electricity_duty']}",
        f"{layout['fppca_label']}: {gt['fppca']}",
        f"{layout['adj_label']}: {gt['adjustments']}",
        f"Net Payable: {gt['net_payable']}",
    ]
    return _render_lines_pdf(layout["title"], lines)


def rasterize_to_image_only_pdf(pdf_bytes: bytes, rng: random.Random) -> bytes:
    """Render page 0 to a slightly rotated/noisy raster and wrap with zero /Font objects."""
    doc = pdfium.PdfDocument(pdf_bytes)
    try:
        page = doc[0]
        bitmap = page.render(scale=1.5)
        img = bitmap.to_pil().convert("L")
    finally:
        doc.close()

    angle = rng.uniform(-1.2, 1.2)
    img = img.rotate(angle, resample=Image.Resampling.BILINEAR, fillcolor=255)

    # Lightweight deterministic Gaussian noise without numpy.
    pixels = img.load()
    width, height = img.size
    step = 4
    for y in range(0, height, step):
        for x in range(0, width, step):
            noise = int(rng.gauss(0, 6))
            if noise:
                val = max(0, min(255, pixels[x, y] + noise))
                pixels[x, y] = val

    out = io.BytesIO()
    img.convert("RGB").save(out, format="PDF", resolution=108.0)
    return out.getvalue()


def encrypt_pdf(pdf_bytes: bytes, password: str) -> bytes:
    reader = PdfReader(io.BytesIO(pdf_bytes))
    writer = PdfWriter()
    for page in reader.pages:
        writer.add_page(page)
    writer.encrypt(password)
    out = io.BytesIO()
    writer.write(out)
    return out.getvalue()


def corrupt_xref_pdf(pdf_bytes: bytes) -> bytes:
    # Truncate right after startxref so PDF readers fail on open.
    marker = pdf_bytes.rfind(b"xref")
    if marker == -1:
        return pdf_bytes[: len(pdf_bytes) // 2]
    return pdf_bytes[: marker + 12] + b"CORRUPT_XREF_DATA"


def _plan_entries(count: int) -> list[dict[str, Any]]:
    # Fixed mix of all 6 categories, repeating cleanly when count > base templates.
    base = [
        # 1. Valid digital GST B2B (intrastate & interstate)
        {"kind": "gst_valid", "intrastate": True},
        {"kind": "gst_valid", "intrastate": False},
        # 2. Invalid digital GST B2B (one per violation)
        {"kind": "gst_invalid", "intrastate": True, "violation": "ERR_GST_INVALID_GSTIN"},
        {"kind": "gst_invalid", "intrastate": True, "violation": "ERR_GST_TAX_MODE_MISMATCH"},
        {"kind": "gst_invalid", "intrastate": False, "violation": "ERR_GST_TOTAL_MISMATCH"},
        {"kind": "gst_invalid", "intrastate": True, "violation": "ERR_GST_MISSING_HSN"},
        # 3. Valid digital DISCOM (all 4 layouts)
        {"kind": "discom_valid", "discom_code": "BESCOM"},
        {"kind": "discom_valid", "discom_code": "MSEDCL"},
        {"kind": "discom_valid", "discom_code": "WBSEDCL"},
        {"kind": "discom_valid", "discom_code": "TATA_POWER"},
        # 4. Invalid digital DISCOM (one per violation)
        {"kind": "discom_invalid", "discom_code": "BESCOM", "violation": "ERR_DISCOM_UNIT_MISMATCH"},
        {"kind": "discom_invalid", "discom_code": "MSEDCL", "violation": "ERR_DISCOM_TOTAL_MISMATCH"},
        {"kind": "discom_invalid", "discom_code": "WBSEDCL", "violation": "ERR_DISCOM_MISSING_CONSUMER_NO"},
        # 5. Scanned image-only DISCOM & GST
        {"kind": "discom_scanned", "discom_code": "TATA_POWER"},
        {"kind": "gst_scanned", "intrastate": True},
        # 6. Poison pills
        {"kind": "poison_encrypted"},
        {"kind": "poison_corrupt_xref"},
        {"kind": "poison_garbage"},
    ]
    return [base[i % len(base)] for i in range(count)]


def generate_corpus(seed: int, out_dir: Path, count: int) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest: list[dict[str, Any]] = []

    for i, spec in enumerate(plan := _plan_entries(count), start=1):
        kind = spec["kind"]
        filename = f"{i:03d}_{kind}.pdf"
        path = out_dir / filename

        if kind in ("gst_valid", "gst_invalid", "gst_scanned"):
            violation = spec.get("violation")
            gt = build_gst_ground_truth(rng, i, spec["intrastate"], violation)
            pdf_bytes = render_gst_pdf(gt)
            if kind == "gst_scanned":
                pdf_bytes = rasterize_to_image_only_pdf(pdf_bytes, rng)
                expected_lane = "docs.ingested.ocr"
            else:
                expected_lane = "docs.ingested.fast"
            entry = {
                "filename": filename,
                "doc_type": "GST_INVOICE",
                "expected_lane": expected_lane,
                "expected_status": "NEEDS_REVIEW" if violation else "VALIDATED",
                "expected_violations": [violation] if violation else [],
                "ground_truth": gt,
            }
        elif kind in ("discom_valid", "discom_invalid", "discom_scanned"):
            violation = spec.get("violation")
            gt = build_discom_ground_truth(rng, i, spec["discom_code"], violation)
            pdf_bytes = render_discom_pdf(gt)
            if kind == "discom_scanned":
                pdf_bytes = rasterize_to_image_only_pdf(pdf_bytes, rng)
                expected_lane = "docs.ingested.ocr"
            else:
                expected_lane = "docs.ingested.fast"
            entry = {
                "filename": filename,
                "doc_type": "DISCOM_BILL",
                "expected_lane": expected_lane,
                "expected_status": "NEEDS_REVIEW" if violation else "VALIDATED",
                "expected_violations": [violation] if violation else [],
                "ground_truth": gt,
            }
        elif kind == "poison_encrypted":
            gt = build_gst_ground_truth(rng, i, True, None)
            pdf_bytes = encrypt_pdf(render_gst_pdf(gt), f"secret-{seed}-{i}")
            entry = {
                "filename": filename,
                "doc_type": "POISON",
                "expected_lane": "docs.dlq",
                "expected_status": "QUARANTINED",
                "expected_violations": ["ERR_POISON_ENCRYPTED"],
                "ground_truth": None,
            }
        elif kind == "poison_corrupt_xref":
            gt = build_gst_ground_truth(rng, i, True, None)
            pdf_bytes = corrupt_xref_pdf(render_gst_pdf(gt))
            entry = {
                "filename": filename,
                "doc_type": "POISON",
                "expected_lane": "docs.dlq",
                "expected_status": "QUARANTINED",
                "expected_violations": ["ERR_POISON_CORRUPT_XREF"],
                "ground_truth": None,
            }
        else:
            pdf_bytes = f"NOT_A_PDF_GARBAGE_{seed}_{i}".encode("ascii")
            entry = {
                "filename": filename,
                "doc_type": "POISON",
                "expected_lane": "docs.dlq",
                "expected_status": "QUARANTINED",
                "expected_violations": ["ERR_POISON_INVALID_PDF"],
                "ground_truth": None,
            }

        path.write_bytes(pdf_bytes)
        manifest.append(entry)

    del plan
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest
