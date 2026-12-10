# RiftPlane — Master Engineering Backlog

## Phase 0: Foundation, Infrastructure & Contracts
- [ ] **RP-001** | `infra/tofu/cluster/` | OpenTofu 3-node `k3d` (1 server, 2 agents) with Flannel/Traefik/ServiceLB/kube-proxy disabled + Cilium eBPF (`kubeProxyReplacement=true`, Hubble enabled). *Gate: `cilium status` green, cluster under 2.5 GB RAM.*
- [ ] **RP-002** | `infra/tofu/gitops/`, `deploy/argocd/` | Argo CD Helm release + App-of-Apps root application syncing `deploy/helm/riftplane/`. *Gate: `riftplane-root` Healthy/Synced.*
- [ ] **RP-003** | `deploy/helm/riftplane/` | Tuned Postgres 16 (`shared_buffers=256MB`), MinIO (`riftplane-raw` bucket), Redpanda (`--memory 1G --smp 1`) + topics (`docs.ingested.fast`, `docs.ingested.ocr`, `docs.validated`, `docs.dlq`). *Gate: all Ready, total RAM under 5.5 GB.*
- [ ] **RP-004** | `migrations/001_init.sql` | Goose migrations for `documents`, `outbox_events`, `extraction_results`, `dlq_records`, partial indexes, and `trg_outbox_notify`. *Gate: Testcontainers constraint + `LISTEN outbox_wakeup` tests pass.*
- [ ] **RP-005** | `proto/riftplane/v1/` | `ingest.proto`, `events.proto`, `buf.yaml`, `buf.gen.yaml` generating Go (`gen/go/`) and Python (`workers/extractor/src/gen/`). *Gate: `buf lint` clean, deterministic `make proto`.*

## Phase 1: Backpressure Edge (`cmd/gateway`)
- [ ] **RP-101** | `internal/aimd/` | Vegas / Little's Law latency-gradient AIMD limiter (`min=4`, `init=16`, `max=128`, 30s baseline decay, EMA `0.2`, per-tenant caps, jittered 100–500 ms `retryAfter`). *Gate: 8 unit tests + `-race` pass.*
- [ ] **RP-102** | `internal/storage/` | MinIO streaming `ClaimCheckUploader` via `io.TeeReader` (`SHA-256`, 25 MiB cap, 128 KiB `/Font`/`/ToUnicode`/`/Encrypt` inspector). *Gate: 6 tests + benchmark under 2 MiB/op heap.*
- [ ] **RP-103** | `internal/outbox/` | Transactional Postgres writer with Tier-1 `(tenant_id, idempotency_key)` dedup, Tier-2 `(tenant_id, sha256)` canonical dedup, and `/Encrypt` fast-quarantine. *Gate: 6 concurrency & atomicity tests pass.*
- [ ] **RP-104** | `cmd/gateway/` | Go gRPC streaming `IngestDocument` server wiring AIMD pre-body shedding, Tier-1 pre-upload check, `io.Pipe` streaming, and graceful shutdown. *Gate: 4 streaming & shedding tests pass.*
- [ ] **RP-105** | `cmd/gateway/`, `internal/telemetry/` | HTTP/2 `POST /v1/documents` multipart proxy + `/metrics` (RED + AIMD gauges) + `/healthz`/`/readyz`. *Gate: `httptest` + Prometheus scrape verified.*
- [ ] **RP-106** | `tools/loadtest/`, `deploy/` | Distroless gateway image (256 MiB limit) + 10x burst `ghz`/`k6` proof under injected DB/MinIO delay. *Gate: 0 OOMKills, flat p99, exact DB row parity.*

## Phase 2: Exactly-Once Core (`cmd/relay` & `cmd/riftctl`)
- [ ] **RP-201** | `cmd/relay/` | Go Outbox Relay (`LISTEN outbox_wakeup` + 250 ms fallback, `FOR UPDATE SKIP LOCKED LIMIT 100`) publishing to Redpanda (`acks=all`, idempotent producer, W3C `traceparent`). *Gate: Testcontainers crash-recovery test with 0 lost events.*
- [ ] **RP-202** | `internal/outbox/` | Outbox batch cleanup/archival retention job + relay lag Prometheus metrics (`riftplane_outbox_unpublished_count`, oldest unpublished age). *Gate: retention + metric tests pass.*
- [ ] **RP-203** | `internal/dlq/` | Shared DLQ persistence contract (`dlq_records` + `docs.dlq` envelope) and monotonic `attempt_epoch` SQL fencing helper. *Gate: stale-epoch write rejection test passes.*
- [ ] **RP-204** | `cmd/riftctl/` | Operator CLI: `riftctl dlq list`, `riftctl dlq inspect <doc_id>`, `riftctl dlq replay <doc_id|--tenant>` (atomic epoch increment + outbox re-insert). *Gate: end-to-end replay integration test passes.*
- [ ] **RP-205** | `tests/e2e/` | Phase 2 Proof Gate: kill relay pod mid-burst and verify 0 dropped events and 0 duplicate commits. *Gate: invariant script passes.*

## Phase 3: PDF & DISCOM Domain Engine (`workers/extractor` & `tools/synthgen`)
- [ ] **RP-301** | `tools/synthgen/` | Seeded deterministic synthetic PDF generator (digital GST B2B, scanned noisy DISCOM bills, math-mismatch invoices, password-locked & corrupt-XRef poison pills). *Gate: reproducible corpus generated in under 10s.*
- [ ] **RP-302** | `workers/extractor/` | Python Redpanda consumer harness (`confluent-kafka` / `aiokafka`), MinIO fetch + `sha256` verification, transient retry (3x exp backoff + full jitter), poison-pill 0-retry quarantine, and epoch-fenced Postgres upsert. *Gate: unit + integration tests pass.*
- [ ] **RP-303** | `workers/extractor/` | Fast-lane PDF text extractor (`pypdfium2` + `pdfplumber`) with self-healing fallback to `docs.ingested.ocr` when average text is less than 30 chars/page (`x-rerouted-from-fast` loop guard). *Gate: fallback & single-hop guard tests pass.*
- [ ] **RP-304** | `workers/extractor/src/parsers/` | Deterministic Indian GST B2B parser + validator (Mod-36 GSTIN check digit, intra/interstate CGST/SGST/IGST rules, ₹1.00 rounding tolerance, HSN/SAC check). *Gate: valid -> `VALIDATED`, bad math -> `NEEDS_REVIEW`.*
- [ ] **RP-305** | `workers/extractor/src/parsers/` | Deterministic DISCOM electricity bill parser (BESCOM, MSEDCL, WBSEDCL, Tata Power layouts) + meter/multiplying-factor/tariff reconciliation validator. *Gate: unit tests across all 4 utility templates pass.*
- [ ] **RP-306** | `workers/extractor/` | Slow-lane OCR worker (`docs.ingested.ocr`) using CPU-only Tesseract/PaddleOCR preprocessing + golden 50-PDF corpus E2E suite. *Gate: 100% deterministic invariant pass on golden corpus.*

## Phase 4: eBPF & Observability Plane
- [ ] **RP-401** | `internal/telemetry/`, `workers/extractor/` | Full OTel SDK tracing across Go gateway -> Postgres Outbox -> Redpanda headers -> Python workers exporting to OTel Collector. *Gate: single connected trace ID spans edge to DB commit.*
- [ ] **RP-402** | `deploy/helm/riftplane/` | Deploy Grafana Beyla (eBPF HTTP/gRPC/SQL auto-instrumentation) + Cilium Hubble metrics export. *Gate: kernel-level TCP retransmit & socket latency metrics visible in Prometheus.*
- [ ] **RP-403** | `deploy/helm/riftplane/` | Deploy single-replica Prometheus, Tempo, and Grafana tuned under 1.5 GB total RAM. *Gate: all targets `UP`, cluster RAM under 9 GB.*
- [ ] **RP-404** | `deploy/grafana/dashboards/` | Provision version-controlled JSON dashboards: (1) Edge RED & AIMD Control Loop, (2) Outbox/Redpanda Lag & DLQ, (3) eBPF Kernel Retransmits & Latency. *Gate: dashboards auto-load with live data.*

## Phase 5: Go Kubernetes SLO Operator (`cmd/operator`)
- [ ] **RP-501** | `cmd/operator/` | Scaffold `kubebuilder` project with `PipelineSLO` CRD (`availabilityTarget`, `fastLaneP99Ms`, `argoAppName`, `burnRateWindows`, `tenantThrottleThreshold`). *Gate: CRD installs cleanly in `k3d`.*
- [ ] **RP-502** | `cmd/operator/` | Prometheus multi-window, multi-burn-rate evaluator (14.4x over 5m/1h critical; 6x over 30m/6h warning) with mockable PromQL client. *Gate: unit tests cover breach, recovery, and noisy-data immunity.*
- [ ] **RP-503** | `cmd/operator/` | Reconciler actions: patch Argo CD rollback / halt sync on critical burn; patch gateway `tenant-throttles` ConfigMap on noisy-tenant warning burn (with live fsnotify reload in gateway). *Gate: fake K8s client reconciler tests pass.*
- [ ] **RP-504** | `tests/slo/` | Phase 5 Proof Gate: deploy intentionally broken worker image (40% transient error injection) and verify automated Argo CD rollback + recorded MTTR. *Gate: rollback triggers automatically without human input.*

## Phase 6: Chaos Game-Day Harness & ₹0 Showcase
- [ ] **RP-601** | `cmd/chaos-runner/` | Fault injection engine: Linux `tc netem` (300 ms jitter, 5% loss), 3-broker Redpanda pod kill mid-burst, and Postgres connection pool saturation. *Gate: deterministic inject + cleanup (always restores `tc qdisc`).*
- [ ] **RP-602** | `cmd/chaos-runner/` | Post-recovery invariant verifier (`zero data loss`, `zero duplicate writes`, `zero gateway OOMKills`) + automated Markdown Incident Postmortem & MTTR report generator. *Gate: generates valid report from live `k3d` run.*
- [ ] **RP-603** | `.github/workflows/chaos-ci.yaml` | Scaled-down GitHub Actions CI chaos verification pipeline running on every commit with green resilience badge. *Gate: CI workflow passes on GitHub runner.*
- [ ] **RP-604** | `docs/showcase/`, `infra/tofu/oci/` | Export static interactive Grafana snapshots + chaos reports for Cloudflare/GitHub Pages + optional Oracle Cloud Always Free ARM (4 OCPU, 24 GB RAM) OpenTofu profile. *Gate: live public showcase URL.*