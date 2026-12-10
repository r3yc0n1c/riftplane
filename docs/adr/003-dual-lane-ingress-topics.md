# ADR-003: Dual-Lane Redpanda Ingress Topics (Fast vs. OCR)
- **Status:** Accepted
- **Context:** Digital GST invoices parse in ~15–50 ms, whereas scanned multi-page DISCOM bills take 2–6 seconds under OCR. Sharing a single topic causes head-of-line blocking and distorts SLO latency budgets.
- **Decision:** Split ingress into `docs.ingested.fast` and `docs.ingested.ocr` using a zero-copy 128 KiB edge header heuristic (`/Font`, `/ToUnicode`), backed by a one-time self-healing handoff from fast workers to the OCR topic when extracted text is under 30 characters per page.
- **Consequences:** Protects fast-lane tail latency and enables independent HPA scaling and SLO targets per lane. Adds minor topic management and requires a `rerouted_from_fast` guard flag to prevent infinite loops.
