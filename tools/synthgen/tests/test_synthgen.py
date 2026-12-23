import json
import re
import subprocess
import sys
import time
from pathlib import Path

from pypdf import PdfReader
from pypdf.errors import PdfReadError

GSTIN_ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
GSTIN_RE = re.compile(r"^[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z]{1}[1-9A-Z]{1}Z[0-9A-Z]{1}$")


def is_valid_gstin(gstin: str) -> bool:
    if not GSTIN_RE.match(gstin):
        return False
    total = 0
    for i, ch in enumerate(gstin[:14]):
        val = GSTIN_ALPHABET.index(ch)
        prod = val * (1 if i % 2 == 0 else 2)
        total += (prod // 36) + (prod % 36)
    expected = GSTIN_ALPHABET[(36 - (total % 36)) % 36]
    return gstin[14] == expected


def run_cli(seed: int, out_dir: Path, count: int = 50) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "synthgen", "--seed", str(seed), "--out", str(out_dir), "--count", str(count)],
        capture_output=True,
        text=True,
        check=True,
    )


def test_deterministic_manifest_and_valid_gstins(tmp_path: Path) -> None:
    out1 = tmp_path / "run1"
    out2 = tmp_path / "run2"
    run_cli(42, out1, 50)
    run_cli(42, out2, 50)

    manifest1 = (out1 / "manifest.json").read_bytes()
    manifest2 = (out2 / "manifest.json").read_bytes()
    assert manifest1 == manifest2

    entries = json.loads(manifest1)
    assert len(entries) == 50

    valid_gst = [e for e in entries if e["doc_type"] == "GST_INVOICE" and e["expected_status"] == "VALIDATED"]
    assert valid_gst
    for entry in valid_gst:
        gt = entry["ground_truth"]
        assert is_valid_gstin(gt["supplier_gstin"]), gt["supplier_gstin"]
        assert is_valid_gstin(gt["buyer_gstin"]), gt["buyer_gstin"]


def test_digital_vs_scanned_pdf_markers(tmp_path: Path) -> None:
    out = tmp_path / "corpus"
    run_cli(42, out, 50)
    entries = json.loads((out / "manifest.json").read_text(encoding="utf-8"))

    digital = [e for e in entries if e["expected_lane"] == "docs.ingested.fast"]
    scanned = [e for e in entries if e["expected_lane"] == "docs.ingested.ocr"]
    assert digital
    assert scanned

    for entry in digital:
        raw = (out / entry["filename"]).read_bytes()
        assert b"/Font" in raw, entry["filename"]
        reader = PdfReader(out / entry["filename"])
        text = reader.pages[0].extract_text() or ""
        assert len(text.strip()) > 30, entry["filename"]

    for entry in scanned:
        raw = (out / entry["filename"]).read_bytes()
        assert b"/Image" in raw, entry["filename"]
        assert b"/Font" not in raw, entry["filename"]


def test_poison_pill_pdfs(tmp_path: Path) -> None:
    out = tmp_path / "corpus"
    run_cli(42, out, 50)
    entries = json.loads((out / "manifest.json").read_text(encoding="utf-8"))

    encrypted = [e for e in entries if "ERR_POISON_ENCRYPTED" in e["expected_violations"]]
    corrupt = [e for e in entries if "ERR_POISON_CORRUPT_XREF" in e["expected_violations"]]
    assert encrypted
    assert corrupt

    for entry in encrypted:
        raw = (out / entry["filename"]).read_bytes()
        assert b"/Encrypt" in raw, entry["filename"]

    for entry in corrupt:
        try:
            PdfReader(out / entry["filename"], strict=True)
        except (PdfReadError, Exception):
            pass
        else:
            raise AssertionError(f"Expected parse error for {entry['filename']}")


def test_50_pdf_corpus_under_10_seconds(tmp_path: Path) -> None:
    out = tmp_path / "perf"
    start = time.monotonic()
    run_cli(42, out, 50)
    elapsed = time.monotonic() - start
    assert elapsed < 10.0, f"50-PDF generation took {elapsed:.2f}s"

