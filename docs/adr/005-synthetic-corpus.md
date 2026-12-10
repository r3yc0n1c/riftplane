# ADR-005: Deterministic Synthetic PDF Corpus for CI and Public Benchmarks
- **Status:** Accepted
- **Context:** Real GST invoices and DISCOM electricity bills contain sensitive PII (GSTINs, consumer numbers, addresses) that cannot be committed to public repositories or GitHub Actions.
- **Decision:** Build a deterministic seeded synthetic PDF generator (`tools/synthgen`) producing digital GST B2B invoices, scanned/noisy DISCOM bills, math-mismatch invoices, and poison-pill PDFs; keep real-world validation samples in a gitignored `testdata/private/` directory.
- **Consequences:** Enables 100% reproducible GitHub Actions chaos verification and public benchmark reports with zero PII leakage.
