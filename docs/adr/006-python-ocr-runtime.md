# ADR-006: Lean CPU-Only Python Worker Stack (Tesseract over PaddleOCR)
- **Status:** Accepted
- **Context:** Phase 3 requires fast digital PDF extraction plus scanned DISCOM OCR within our 8–10 GB local cluster RAM budget and 0 GPU constraint. PaddleOCR pulls ~1.5–2 GB of runtime/framework wheels and spikes RAM under concurrency.
- **Decision:** Standardize `workers/extractor` on Python 3.12 managed with `uv`, using:
  - Transport & Storage: `confluent-kafka` (C `librdkafka`, manual offset commits), `psycopg[binary]` (v3), `minio`.
  - Fast Lane: `pypdfium2` + `pdfplumber`.
  - OCR Lane: `pypdfium2` (200–300 DPI rasterization) + `Pillow` grayscale/threshold preprocessing + system `tesseract-ocr` (`pytesseract`).
  - Dual-Write Elimination: Workers commit `extraction_results` / `dlq_records` + `outbox_events` (`docs.validated` or `docs.dlq`) inside one PostgreSQL transaction so `cmd/relay` owns Redpanda delivery. Only the single-hop fast-to-OCR fallback publishes directly to `docs.ingested.ocr` (with `x-rerouted-from-fast: "true"`, flushed *before* committing the fast-lane offset).
- **Consequences:** Keeps both `worker-fast` (`memory: 256Mi`) and `worker-ocr` (`memory: 512Mi`) lightweight and deterministic in local `k3d` and GitHub Actions CI.