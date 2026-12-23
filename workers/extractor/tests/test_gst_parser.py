from __future__ import annotations

import json
import subprocess
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from riftplane.v1 import events_pb2

from parsers.gst_invoice import parse_gst_invoice
from text_extractor import extract_fast_pdf
from validators.gst import validate_gst_invoice

SYNTHGEN_DIR = Path(__file__).resolve().parents[3] / "tools" / "synthgen"


@pytest.fixture(scope="module")
def gst_fixtures(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    out = tmp_path_factory.mktemp("synth_rp304")
    script = (
        "import json, random; from pathlib import Path; "
        "from synthgen.generator import build_gst_ground_truth, corrupt_gstin, render_gst_pdf; "
        f"out = Path({str(out)!r}); rng = random.Random(101); "
        "intra = build_gst_ground_truth(rng, idx=1, intrastate=True); "
        "inter = build_gst_ground_truth(rng, idx=2, intrastate=False); "
        "(out/'intra.pdf').write_bytes(render_gst_pdf(intra)); "
        "(out/'inter.pdf').write_bytes(render_gst_pdf(inter)); "
        "(out/'data.json').write_text(json.dumps({"
        "'intra': intra, 'inter': inter, "
        "'bad_supplier_gstin': corrupt_gstin(intra['supplier_gstin'])"
        "}));"
    )
    subprocess.run(
        ["uv", "run", "--directory", str(SYNTHGEN_DIR), "python", "-c", script],
        check=True,
    )
    data = json.loads((out / "data.json").read_text(encoding="utf-8"))
    data["intra_pdf"] = (out / "intra.pdf").read_bytes()
    data["inter_pdf"] = (out / "inter.pdf").read_bytes()
    return data


def _extract_text(pdf_bytes: bytes) -> str:
    event = events_pb2.DocumentIngestedEvent(doc_id="doc-gst-1", tenant_id="t1")
    result = extract_fast_pdf(pdf_bytes, event, {})
    return result["extracted_json"]["text"]


def _copy_invoice(inv: dict[str, Any]) -> dict[str, Any]:
    return json.loads(json.dumps(inv))


def test_valid_intrastate_and_interstate_gst_pdfs_validate_cleanly(
    gst_fixtures: dict[str, Any],
) -> None:
    for key in ("intra", "inter"):
        text = _extract_text(gst_fixtures[f"{key}_pdf"])
        parsed = parse_gst_invoice(text)
        assert parsed == gst_fixtures[key]
        assert validate_gst_invoice(parsed) == []


@pytest.mark.parametrize(
    ("delta", "expected_violations"),
    [
        (Decimal("0.99"), []),
        (Decimal("1.00"), []),
        (Decimal("1.01"), ["ERR_GST_TOTAL_MISMATCH"]),
        (Decimal("-1.01"), ["ERR_GST_TOTAL_MISMATCH"]),
    ],
)
def test_rounding_tolerance_boundary(
    gst_fixtures: dict[str, Any],
    delta: Decimal,
    expected_violations: list[str],
) -> None:
    inv = _copy_invoice(gst_fixtures["intra"])
    inv["grand_total"] = f"{Decimal(inv['grand_total']) + delta:.2f}"
    assert validate_gst_invoice(inv) == expected_violations


def test_bad_gstin_checksum_triggers_invalid_gstin(gst_fixtures: dict[str, Any]) -> None:
    inv = _copy_invoice(gst_fixtures["intra"])
    inv["supplier_gstin"] = gst_fixtures["bad_supplier_gstin"]
    assert validate_gst_invoice(inv) == ["ERR_GST_INVALID_GSTIN"]


def test_tax_mode_mismatch_intrastate_and_interstate(gst_fixtures: dict[str, Any]) -> None:
    intra = _copy_invoice(gst_fixtures["intra"])
    intra["igst"] = f"{Decimal(intra['cgst']) + Decimal(intra['sgst']):.2f}"
    intra["cgst"] = "0.00"
    intra["sgst"] = "0.00"
    assert validate_gst_invoice(intra) == ["ERR_GST_TAX_MODE_MISMATCH"]

    inter = _copy_invoice(gst_fixtures["inter"])
    half = (Decimal(inter["igst"]) / Decimal("2")).quantize(Decimal("0.01"))
    inter["cgst"] = f"{half:.2f}"
    inter["sgst"] = f"{half:.2f}"
    inter["igst"] = "0.00"
    assert validate_gst_invoice(inter) == ["ERR_GST_TAX_MODE_MISMATCH"]


@pytest.mark.parametrize("bad_hsn", ["", "123", "12345", "1234567", "ABCD"])
def test_missing_or_invalid_hsn_triggers_violation(
    gst_fixtures: dict[str, Any], bad_hsn: str
) -> None:
    inv = _copy_invoice(gst_fixtures["intra"])
    inv["line_items"][0]["hsn_sac"] = bad_hsn
    assert validate_gst_invoice(inv) == ["ERR_GST_MISSING_HSN"]


def test_empty_line_items_triggers_missing_hsn(gst_fixtures: dict[str, Any]) -> None:
    inv = _copy_invoice(gst_fixtures["intra"])
    inv["line_items"] = []
    assert validate_gst_invoice(inv) == ["ERR_GST_MISSING_HSN"]


def test_multi_violation_invoice_reports_all_codes_sorted(
    gst_fixtures: dict[str, Any],
) -> None:
    inv = _copy_invoice(gst_fixtures["intra"])
    inv["supplier_gstin"] = gst_fixtures["bad_supplier_gstin"]
    inv["igst"] = "100.00"
    inv["grand_total"] = "1.00"
    inv["line_items"][0]["hsn_sac"] = "99"

    assert validate_gst_invoice(inv) == [
        "ERR_GST_INVALID_GSTIN",
        "ERR_GST_MISSING_HSN",
        "ERR_GST_TAX_MODE_MISMATCH",
        "ERR_GST_TOTAL_MISMATCH",
    ]


def test_parse_gst_invoice_ocr_gstin_slot_normalization() -> None:
    text = (
        "TAX INVOICE\n"
        "Supplier GSTIN: O7JIOMV0407E4Z4\n"
        "Buyer GSTIN: O7JIOMV0407E429\n"
        "Place of Supply: 07\n"
        "Item: Widget | HSN/SAC: 84713010 | Qty: 1 | Rate: 100.00\n"
        "Taxable Value: 100.00\n"
        "CGST: 9.00\n"
        "SGST: 9.00\n"
        "IGST: 0.00\n"
        "Cess: 0.00\n"
        "Grand Total: 118.00\n"
    )
    # Without ocr_mode, raw string is preserved untouched.
    digital = parse_gst_invoice(text)
    assert digital["supplier_gstin"] == "O7JIOMV0407E4Z4"

    # With ocr_mode=True, strict digit/letter/Z slots are normalized.
    parsed = parse_gst_invoice(text, ocr_mode=True)
    assert parsed["supplier_gstin"] == "07JIOMV0407E4Z4"
    # Buyer GSTIN normalizes slots (O->0, 2->Z at index 13) but bad check digit (9) still fails validator.
    assert parsed["buyer_gstin"] == "07JIOMV0407E4Z9"
    assert "ERR_GST_INVALID_GSTIN" in validate_gst_invoice(parsed)
