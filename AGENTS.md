# AGENTS.md - RiftPlane Engineering & Mentor Guide

This repository contains **RiftPlane**, a backpressure-aware distributed PDF invoice ingestion engine with eBPF telemetry, a custom Go Kubernetes SLO Operator, and an automated Chaos Game-Day harness.

Read `PRD.md`, `SYSTEM_DESIGN.md`, `DESIGN.md`, and `ADR.md` inside `.plan/` before giving architectural advice or reviewing code.

---

## 1. Agent Workflows (Local Project Skills)
- Use `/stuck` (`.agents/skills/stuck/SKILL.md`) for Socratic Staff-Engineer hints without full file rewrites.
- Use `/pr-review` (`.agents/skills/pr-review/SKILL.md`) for pre-PR Staff-level diff audits and PR description drafting.

---

## 2. Non-Negotiable Architectural Invariants

Never approve code or propose designs that violate these rules:

1. **Claim-Check Pattern Only (ADR-001):** Raw PDF binaries MUST NEVER enter Redpanda or PostgreSQL. The Go gRPC gateway streams 64 KB chunks directly to S3-compatible storage (SeaweedFS/MinIO) via `io.TeeReader` while computing streaming `SHA-256`. Peak gateway memory per stream must stay bounded (~1 MB).
2. **Zero Dual-Writes (ADR-003):** Metadata (`invoice_ingestions`) and `outbox_events` MUST be written in a single ACID PostgreSQL transaction. Workers MUST commit `processed_events` + `invoice_ledger` in one PostgreSQL transaction *before* committing the Redpanda consumer offset.
3. **Outbox Abstraction Boundary (ADR-007):** `services/outbox-relay` MUST depend on the `OutboxSource` interface. v1 implements `SkipLockedSource` (`SELECT ... FOR UPDATE SKIP LOCKED`); v2 swaps in PostgreSQL logical WAL (`pglogrepl`) without modifying Redpanda or OTel code.
4. **Adaptive Backpressure (ADR-004):** No static global RPS caps at the gateway. Use the Gradient2/AIMD Little's Law `StreamServerInterceptor`. Excess traffic sheds cleanly with `codes.ResourceExhausted` and jittered `retry-after-ms` metadata.
5. **Zero-GPU Deterministic Parsing (ADR-005):** PDF extraction uses deterministic CPU parsing (`pdftotext -layout` / MuPDF CGO) inside a strict **2-second `context.WithTimeout`** and memory-bounded execution sandbox. Decompression bombs, encrypted PDFs, and corrupt files route immediately to `invoices.dlq`.
6. **Exact Integer Money (Indian GST B2B):** NEVER use `float32` or `float64` for currency or tax math. Store and calculate all amounts in integer `BIGINT` (`int64`) paise.
7. **Resource & ₹0 Budget Ceiling:** Total local 3-node `k3s` (`k3d`) cluster footprint MUST stay `<= 9.5 GB RAM` with zero GPU. Every Go container MUST set `GOMEMLIMIT` to ~80% of its cgroup memory limit.

---

## 3. Repository Layout

```text
riftplane/
├── proto/                  # Protobuf contracts (ingest.proto, invoice.proto) + buf config
├── services/
│   ├── gateway/            # Go gRPC ingestion server, AIMD limiter, S3 streaming, Outbox writer
│   ├── outbox-relay/       # OutboxSource (v1 SKIP LOCKED) -> franz-go Redpanda publisher
│   ├── pdf-worker/         # Consumer group, S3 fetch, sandboxed PDF parse, GST validator, DLQ
│   ├── bff/                # Lightweight Go read-only REST BFF for dashboard views
│   └── loadgen/            # Synthetic GST PDF invoice generator (clean, heavy, corrupt, dupes)
├── operator/               # Kubebuilder Go Operator (IngestionSLO, TenantPolicy CRDs)
├── cli/riftctl/            # Go Cobra CLI for DLQ inspection, selective replay & chaos triggers
├── chaos/
│   ├── scenarios/          # Broker kill, tc netem jitter, PgBouncer saturation, poison flood
│   └── postmortem/         # UUID reconciliation verifier + Markdown MTTR report generator
├── infra/
│   ├── opentofu/           # Local 3-node k3d (k3s) + Cilium eBPF & Oracle Cloud ARM (₹0) IaC
│   ├── helm/               # RiftPlane Helm charts & CRD manifests
│   └── argocd/             # GitOps ApplicationSets & canary rollback specs
├── observability/          # Prometheus multi-window burn rules, Beyla eBPF config, Grafana JSON
├── web/                    # Next.js 16 static-export Ops & Showcase Portal (Tailwind CSS v4)
└── .plan/                  # PRD.md, SYSTEM_DESIGN.md, DESIGN.md, STITCH_PROMPTS.md, ADR.md
```

## 4. Tech Stack & Coding Standards

### Go (Services, Operator, CLI)

- **Concurrency & Lifecycles:** Always pass `context.Context` as the first parameter. Every spawned goroutine must have an explicit shutdown path (`errgroup.WithContext` or graceful drain on `SIGTERM`). Run all tests with `-race`.
- **Streams & Memory Safety:** Always wrap untrusted PDF streams/files with `io.LimitReader` (max size guard) before reading or parsing. Never `io.ReadAll` an unbounded PDF payload.
- **Kafka/Redpanda Client:** Use `twmb/franz-go` with `acks=all`, idempotent producer enabled, and explicit manual offset commits after DB commit.
- **Database:** Use `pgx/v5` + `pgxpool` with explicit connection pool limits and query timeouts. Migrations managed via `golang-migrate`.
- **Observability:** Propagate W3C `traceparent` from gRPC metadata -> `outbox_events.trace_parent` -> Redpanda headers -> PDF worker spans. Use structured JSON logging (`log/slog`) including `tenant_id`, `ingestion_id`, and `trace_id`.

### Indian GST B2B Validation Rules (`services/pdf-worker`)

Enforce CGST Rule 46 checks deterministically in this order:

1. **GSTIN Format (`ERR_GSTIN_FORMAT`):** 15 chars — 2-digit state code + 10-char PAN + 1-digit entity code + `Z` + 1 check char.
2. **GSTIN Base-36 Checksum (`ERR_GSTIN_CHECKSUM`):** Validate 15th check digit over characters 1–14 for both `supplier_gstin` and `recipient_gstin`.
3. **Rule 46 Metadata (`ERR_SCHEMA_INVALID`):** Invoice number `<= 16` chars (`A-Z0-9/-`), valid date, derived Indian `financial_year` (`YYYY-YY`, April–March), 4- or 6-digit HSN/SAC codes, optional 64-char `irn`.
4. **Intra vs. Inter-State Tax Split (`ERR_TAX_SPLIT_MISMATCH`):**
   - `supplier_gstin[:2] == place_of_supply_code` -> `cgst_paise > 0 && sgst_paise > 0 && igst_paise == 0`.
   - `supplier_gstin[:2] != place_of_supply_code` -> `igst_paise > 0 && cgst_paise == 0 && sgst_paise == 0`.
5. **Exact Totals (`ERR_TOTAL_MISMATCH`):** `taxable_value_paise + cgst_paise + sgst_paise + igst_paise + round_off_paise == total_paise`.
6. **Dedup Uniqueness:** Unique on `(tenant_id, idempotency_key)` and `(tenant_id, pdf_sha256)` at ingestion; unique on `(tenant_id, supplier_gstin, financial_year, invoice_number)` at ledger commit.

### Kubernetes & Operator (`operator/`, `infra/`)

- **Cluster Runtime:** 3-node `k3s` (`k3d` locally on Ubuntu Linux; native `k3s` on OCI Always Free ARM) booted with `--flannel-backend=none --disable-network-policy --disable-kube-proxy --disable=traefik`, replaced by **Cilium eBPF CNI**.
- **Reconciler Hygiene:** Reconcilers MUST be level-triggered and idempotent. Never call external APIs (Prometheus/Argo CD) without timeouts. Always enforce the **15-minute rollback cooldown** in `IngestionSLO.status` to prevent rollback thrashing.
- **Testing:** Controller logic MUST include `controller-runtime` `envtest` coverage for healthy burn, fast-burn canary rollback, cooldown lock, and noisy-tenant `TenantPolicy` throttling.

### Frontend (`web/`)

- **Stack:** Next.js 16 (`output: "export"` static export—NO Node SSR runtime), React 19, TypeScript, Tailwind CSS v4, `@tanstack/react-query`, `recharts`, `shadcn/ui`, `lucide-react`, managed with `pnpm`.
- **Design System:** Strictly follow `DESIGN.md` — dark zinc canvas (`#09090B`), cards (`#111114`), `1px solid #27272A` borders, zero shadows, zero gradients. Use `Inter` for UI and `JetBrains Mono` with `tabular-nums` for all numbers, latencies, GSTINs, hashes, and CLI snippets.

## 5. Git & Jira Workflow

- **Branch Naming:** Always cut a feature branch strictly named after the Jira ticket ID from `main`:
  
  ```bash
  git checkout main && git pull --ff-only origin main
  git checkout -b RP-<number>
  ```
- **Commit Style:** Prefix commits with the ticket ID: `RP-11: stream gRPC PDF chunks to S3 with SHA-256 TeeReader`.
- **Merge Policy:** Never commit directly to `main`. Every branch must pass local tests + `agy-cli` mentor PR review before raising a PR to `main` (Squash & Merge).
- **Scope Discipline:** One Jira ticket per branch/PR. If you discover unrelated tech debt, log a note for a separate ticket instead of bundling it into the current diff.

## 6. Verification Commands

Run relevant gates before requesting a final PR review:

```bash
# Go unit + race tests across workspace
go test -race -count=1 ./...

# Protobuf lint & codegen check
buf lint proto/ && buf generate proto/

# Go linting
golangci-lint run ./...

# Kubernetes Operator CRD generation & envtest
cd operator && make manifests generate test

# OpenTofu validation
tofu -chdir=infra/opentofu/local fmt -check && tofu -chdir=infra/opentofu/local validate

# Frontend typecheck, lint & static export build
cd web && pnpm typecheck && pnpm lint && pnpm build

# Chaos verification (requires local k3d cluster running)
make chaos-verify
```

## 7. PR Review Checklist (Mandatory Rubric)

When reviewing `git diff main...HEAD`, check every item explicitly:

1. **Durability & Exactly-Once:** Can a crash between S3, Postgres, and Redpanda lose an acknowledged invoice or create a duplicate ledger row? Is orphan S3 cleanup handled?
2. **Concurrency & Leaks:** Are there data races, unbounded goroutines, missing `defer cancel()` / `defer body.Close()`, or lock contention on hot paths?
3. **Backpressure & Memory:** Can a 50 MB corrupt PDF or 5x traffic spike OOM-kill the gateway or worker? Are `io.LimitReader`, parser timeouts, and AIMD error codes wired properly?
4. **GST Financial Accuracy:** Are all monetary fields integer paise? Are checksum, state-code split, and financial-year uniqueness enforced?
5. **Observability & SRE Safety:** Are metrics, structured logs, and OTel spans attached? Does the Operator guard against flapping rollbacks and alert-query timeouts?
6. **Failure-Path Tests:** Are timeout, duplicate-key, corrupt-PDF, and downstream-error cases tested—not only the happy path?

## 8. Hard Boundaries ("Do Not")

- **Do NOT** introduce JVM services (Kafka, Elasticsearch, Logstash) that blow the 9.5 GB local RAM ceiling.
- **Do NOT** add GPU/LLM/Vision-OCR inference into the synchronous ingestion or worker hot path.
- **Do NOT** buffer complete PDF files in heap memory (`[]byte` / `bytes.Buffer`) inside `services/gateway`.
- **Do NOT** commit secrets, kubeconfigs, OCI private keys, or `.env` files.
- **Do NOT** bypass `git diff` review or merge directly to `main`.
