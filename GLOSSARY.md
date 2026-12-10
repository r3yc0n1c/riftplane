# RiftPlane Glossary

- **AIMD Limiter:** Additive Increase / Multiplicative Decrease adaptive concurrency controller at the Go gRPC edge, derived from Little's Law ($L = \lambda W$) and latency-gradient tracking.
- **Attempt Epoch (`attempt_epoch`):** Monotonically increasing integer on each document row. Incremented by `riftctl` on DLQ replay to fence off stale/zombie workers from overwriting newer extraction results.
- **Canonical Document (`canonical_doc_id`):** Reference to an already-`VALIDATED` document with the same `(tenant_id, sha256)`, allowing Tier-2 content deduplication without re-running extraction.
- **Claim-Check Pattern:** Storing raw PDF binaries in object storage (MinIO/S3) at the edge and transmitting only a compact metadata + `s3_uri` Protobuf envelope through Postgres and Redpanda.
- **DISCOM Bill:** Indian electricity distribution utility bill (e.g., BESCOM, MSEDCL, WBSEDCL, Tata Power) containing meter readings, multiplying factors, slabbed energy charges, fixed charges, FPPCA, and electricity duty.
- **Fast Lane (`docs.ingested.fast`):** Redpanda ingress topic for digital text-native PDFs with embedded `/Font` or `/ToUnicode` tables.
- **OCR Lane (`docs.ingested.ocr`):** Redpanda ingress topic for scanned/image-only PDFs or fast-lane fallbacks yielding fewer than 30 extractable characters per page.
- **Needs Review (`NEEDS_REVIEW`):** Terminal business state where PDF extraction succeeded cleanly, but deterministic financial/domain rules failed (e.g., vendor GST math mismatch). Counts as a **successful** infrastructure execution for SLO burn-rate math.
- **Poison Pill (`POISON_PILL`):** Structurally unprocessable input (password-encrypted PDF, corrupt XRef/EOF, decompression bomb). Routed immediately to `docs.dlq` with zero retries.
- **Transactional Outbox:** Writing the `documents` row and `outbox_events` row inside a single PostgreSQL ACID transaction so broker publishing is guaranteed at-least-once without dual-write races.
