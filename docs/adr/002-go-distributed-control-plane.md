# ADR-002: Go Distributed Control Plane with Python PDF Extraction Workers
- **Status:** Accepted
- **Context:** High-throughput concurrency control, Kubernetes Operators, and eBPF-aligned networking are strongest in Go, whereas real-world Indian GST invoices and DISCOM bills require mature PDF layout extraction (`pypdfium2`, `pdfplumber`) and OCR tooling.
- **Decision:** Build `gateway`, `relay`, `operator`, `riftctl`, and `chaos-runner` in idiomatic Go; isolate document parsing, OCR, and deterministic domain validation inside a stateless Python worker pool consuming from Redpanda.
- **Consequences:** Keeps all distributed systems primitives low-memory and strongly typed in Go while avoiding fragile Go PDF parsing libraries. Requires maintaining shared Protobuf contracts across Go and Python builds.
