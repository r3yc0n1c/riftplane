# RiftPlane — Technical Specification (v1.0)

## 1. Objective & Resource Envelope
RiftPlane is a backpressure-aware, horizontally scalable ingestion and stateful streaming engine for Indian GST B2B PDF invoices and DISCOM electricity bills.

- **Local Cluster Budget:** 3-node `k3d` cluster + Redpanda (`--memory 1G --smp 1`, 3 brokers during chaos runs) + PostgreSQL (`shared_buffers=256MB`) + MinIO + OTel/Prometheus/Grafana/Tempo + Go/Python services within **8–10 GB RAM** and **0 GPU**.
- **Zero-Cost Hosting:** Scaled-down chaos verification in GitHub Actions CI on every commit; interactive Grafana snapshots and postmortem reports on Cloudflare Pages / GitHub Pages; optional 24/7 deployment on Oracle Cloud Always Free ARM (4 OCPUs, 24 GB RAM).

---

## 2. End-to-End Ingestion & Streaming Contract

### 2.1 Protobuf Edge API (`proto/riftplane/v1/ingest.proto`)
Client streams metadata in Frame 1 so the gateway executes AIMD admission and Tier-1 idempotency checks *before* accepting up to 25 MiB of binary PDF chunks.

```protobuf
syntax = "proto3";
package riftplane.v1;
option go_package = "[github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1;riftplanev1](https://github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1;riftplanev1)";

enum DocType {
  DOC_TYPE_AUTO = 0;
  DOC_TYPE_GST_INVOICE = 1;
  DOC_TYPE_DISCOM_BILL = 2;
}

message DocumentMetadata {
  string tenant_id = 1;
  string idempotency_key = 2;
  DocType doc_type = 3;
  string filename = 4;
  int64 content_length_bytes = 5;
}

message IngestDocumentRequest {
  oneof payload {
    DocumentMetadata metadata = 1;
    bytes chunk = 2;
  }
}

message IngestDocumentResponse {
  string doc_id = 1;
  string status = 2;             // INGESTED, VALIDATED, NEEDS_REVIEW, QUARANTINED
  bool deduplicated = 3;
  string canonical_doc_id = 4;
  string assigned_lane = 5;      // fast, ocr, or skipped
}

service IngestionService {
  rpc IngestDocument(stream IngestDocumentRequest) returns (IngestDocumentResponse);
}
```

### 2.2 Redpanda Event Envelope (`DocumentIngestedEvent`)

Published as serialized Protobuf bytes in `outbox_events.payload`.

- **Topics:** `docs.ingested.fast`, `docs.ingested.ocr`, `docs.validated`, `docs.dlq`.
- **Partition Key:** `tenant_id` (preserves per-tenant ordering and isolates noisy-tenant lag).
- **Headers:** `traceparent` (W3C Trace Context), `x-attempt-epoch`, `x-rerouted-from-fast`.
- **Producer Config:** `acks=all`, `enable.idempotence=true`, `compression=zstd`.

## 3\. Adaptive Concurrency & Backpressure (AIMD Limiter)

Implemented in `internal/aimd` as a gRPC stream interceptor + HTTP middleware per gateway pod.

### Parameters

- `min_limit = 4`, `initial_limit = 16`, `max_limit = 128`
- `max_payload_bytes = 25 * 1024 * 1024` (25 MiB hard cap)
- `rtt_min_window = 30s` (sliding/decaying minimum baseline RTT)
- `ema_alpha = 0.2` (smoothing factor for $RTT\_{\\text{curr}}$)

### Control Loop

1. **Admission (Pre-Stream):**
   - If `inflight >= current_limit`: reject immediately with gRPC `codes.ResourceExhausted` (HTTP `429`) and metadata `retry-after-ms` jittered between `100` and `500`.
   - Enforce per-tenant quota override if pushed by the K8s SLO Operator (`tenant_throttles` ConfigMap/watch).
2. **Completion Update:**
   - Compute gradient $g = \\frac{RTT\_{\\min}}{RTT\_{\\text{curr}}}$.
   - **Multiplicative Decrease:** On MinIO/Postgres timeout, storage `503`, or $g < 0.5$:
     
     $$\\text{limit} = \\max(4, \\lfloor \\text{limit} \\times 0.7 \\rfloor)$$
     - **Additive Increase:** On clean completion when `inflight >= 0.8 * limit` and $g \\ge 0.8$:
     
     $$\\text{limit} = \\min(128, \\text{limit} + 1)$$
     

## 4\. Claim-Check Streaming & PostgreSQL Outbox (`migrations/001_init.sql`)

### Edge Streaming Flow

1. Receive Frame 1 (`DocumentMetadata`). Check `SELECT doc_id, status, canonical_doc_id FROM documents WHERE tenant_id = $1 AND idempotency_key = $2`. If found, return immediately (`deduplicated = true`).
2. Stream incoming chunks via `io.TeeReader` simultaneously into:
   - `sha256.New()` hasher
   - Bounded `128 KiB` inspection ring buffer (scans for PDF magic `%PDF-`, `/Encrypt`, `/Font`, `/ToUnicode`)
   - MinIO `PutObject` to `s3://riftplane-raw/{tenant_id}/{yyyy-mm}/{doc_id}.pdf` (abort multipart upload if stream fails or exceeds 25 MiB).
3. Inside one PostgreSQL transaction:
   - Check Tier-2 content dedup: `SELECT doc_id FROM documents WHERE tenant_id = $1 AND sha256 = $2 AND status = 'VALIDATED' LIMIT 1`.
   - If found: insert `documents` row with `status = 'VALIDATED'` and `canonical_doc_id` set; skip `outbox_events`.
   - Otherwise: insert `documents` (`status = 'INGESTED'`) and `outbox_events` (target topic `docs.ingested.fast` if `/Font` or `/ToUnicode` detected, else `docs.ingested.ocr`; if `/Encrypt` detected, route straight to `docs.dlq` with `POISON_PILL`).

### Schema

```sql
CREATE TABLE documents (
    doc_id           UUID PRIMARY KEY,
    tenant_id        TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL,
    doc_type         TEXT NOT NULL CHECK (doc_type IN ('GST_INVOICE', 'DISCOM_BILL', 'AUTO')),
    sha256           CHAR(64) NOT NULL,
    s3_uri           TEXT NOT NULL,
    canonical_doc_id UUID NULL REFERENCES documents(doc_id),
    status           TEXT NOT NULL CHECK (status IN ('INGESTED', 'VALIDATED', 'NEEDS_REVIEW', 'QUARANTINED')),
    attempt_epoch    INT NOT NULL DEFAULT 1,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX idx_documents_tenant_sha256_validated
    ON documents (tenant_id, sha256)
    WHERE status = 'VALIDATED';

CREATE TABLE outbox_events (
    id            BIGSERIAL PRIMARY KEY,
    doc_id        UUID NOT NULL REFERENCES documents(doc_id),
    topic         TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    payload       BYTEA NOT NULL,
    trace_context TEXT NOT NULL,
    attempt_epoch INT NOT NULL DEFAULT 1,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ NULL
);

CREATE INDEX idx_outbox_unpublished
    ON outbox_events (id)
    WHERE published_at IS NULL;

CREATE TABLE extraction_results (
    doc_id           UUID PRIMARY KEY REFERENCES documents(doc_id),
    tenant_id        TEXT NOT NULL,
    attempt_epoch    INT NOT NULL,
    detected_type    TEXT NOT NULL CHECK (detected_type IN ('GST_INVOICE', 'DISCOM_BILL')),
    extracted_json   JSONB NOT NULL,
    violation_codes  TEXT[] NOT NULL DEFAULT '{}',
    parser_version   TEXT NOT NULL,
    processed_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE dlq_records (
    id              BIGSERIAL PRIMARY KEY,
    doc_id          UUID NOT NULL REFERENCES documents(doc_id),
    tenant_id       TEXT NOT NULL,
    attempt_epoch   INT NOT NULL,
    failure_class   TEXT NOT NULL CHECK (failure_class IN ('POISON_PILL', 'TRANSIENT_EXHAUSTED')),
    error_reason    TEXT NOT NULL,
    source_topic    TEXT NOT NULL,
    replayed_at     TIMESTAMPTZ NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION notify_outbox_event() RETURNS trigger AS $$ BEGIN PERFORM pg_notify('outbox_wakeup', ''); RETURN NULL; END; $$ LANGUAGE plpgsql;

CREATE TRIGGER trg_outbox_notify
    AFTER INSERT ON outbox_events
    FOR EACH STATEMENT EXECUTE FUNCTION notify_outbox_event();
```

## 5\. Worker Execution, Retries, Quarantine & Epoch Fencing

### Processing Pipeline (`workers/extractor`)

1. Pull batch from `docs.ingested.fast` or `docs.ingested.ocr` with manual offset commit.
2. Fetch PDF from MinIO using `s3_uri` and verify `sha256` integrity.
3. **Self-Healing Fallback:** On `docs.ingested.fast`, if extracted text averages fewer than 30 characters/page and `x-rerouted-from-fast != "true"`, publish to `docs.ingested.ocr` with `x-rerouted-from-fast: "true"` and commit offset.
4. **Error Classification:**
   - `POISON_PILL` (encrypted PDF, broken XRef/EOF, decompression bomb > 250 MiB uncompressed, non-PDF bytes): **0 retries** -> persist `dlq_records`, update `documents.status = 'QUARANTINED'`, publish to `docs.dlq`, commit offset.
   - `TRANSIENT` (MinIO `503`, Postgres connection pool exhaustion, network reset): **3 retries** with exponential backoff + full jitter (`200 ms`, `800 ms`, `3200 ms`). On exhaustion -> `dlq_records` (`TRANSIENT_EXHAUSTED`), `QUARANTINED`, `docs.dlq`.
5. **Epoch-Fenced Idempotent Commit:**   
   ```sql
   INSERT INTO extraction_results (doc_id, tenant_id, attempt_epoch, detected_type, extracted_json, violation_codes, parser_version)
   VALUES ($1, $2, $3, $4, $5, $6, $7)
   ON CONFLICT (doc_id) DO UPDATE
   SET attempt_epoch = EXCLUDED.attempt_epoch,
       extracted_json = EXCLUDED.extracted_json,
       violation_codes = EXCLUDED.violation_codes,
       parser_version = EXCLUDED.parser_version,
       processed_at = now()
   WHERE extraction_results.attempt_epoch <= EXCLUDED.attempt_epoch;
   ```
6. **`riftctl dlq replay`:** Increments `documents.attempt_epoch = attempt_epoch + 1`, sets `status = 'INGESTED'`, marks `dlq_records.replayed_at = now()`, and inserts a fresh `outbox_events` row atomically.

## 6\. Deterministic Domain Validators (Business vs. SLO Separation)

Any document failing these deterministic checks is persisted with `status = 'NEEDS_REVIEW'` and non-empty `violation_codes`. It is counted as a **successful pipeline execution** in SLO burn-rate metrics.

### Indian GST B2B Invoice Rules

- `ERR_GST_INVALID_GSTIN`: Supplier or buyer GSTIN fails regex `^[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z]{1}[1-9A-Z]{1}Z[0-9A-Z]{1}$` or Luhn mod-36 check digit.
- `ERR_GST_TAX_MODE_MISMATCH`: Same 2-digit state prefix must have `IGST == 0` and `abs(CGST - SGST) <= 0.01`; different state prefix must have `CGST == 0`, `SGST == 0`, and `IGST > 0`.
- `ERR_GST_TOTAL_MISMATCH`: `abs((taxable_value + cgst + sgst + igst + cess) - grand_total) > 1.00`.
- `ERR_GST_MISSING_HSN`: Line items missing 4/6/8-digit HSN/SAC code.

### DISCOM Electricity Bill Rules

- `ERR_DISCOM_UNIT_MISMATCH`: `abs(((closing_reading - opening_reading) * multiplying_factor) - billed_units) > 1.0`.
- `ERR_DISCOM_TOTAL_MISMATCH`: `abs((energy_charge + fixed_charge + electricity_duty + fppca + adjustments) - net_payable) > 1.00`.
- `ERR_DISCOM_MISSING_CONSUMER_NO`: Missing or malformed consumer/CA/account identifier.

## 7\. Observability, SLO Operator & Chaos Invariants (Phases 4–6 Hooks)

### Multi-Window, Multi-Burn-Rate SLOs (`PipelineSLO` CRD)

- **Availability SLO:** 99.5% of non-429 ingested requests reach `VALIDATED`, `NEEDS_REVIEW`, or valid `POISON_PILL` quarantine without `5xx` or `TRANSIENT_EXHAUSTED`.
- **Fast-Lane Latency SLO:** p99 end-to-end processing time under `1500 ms`.
- **Burn-Rate Triggers:**
  - Critical (2% error budget in 1h: burn rate `14.4x` over 5m & 1h windows): Operator halts canary progression and triggers Argo CD rollback.
  - Warning (5% error budget in 6h: burn rate `6x` over 30m & 6h windows): Operator applies per-tenant throttle to any tenant exceeding 50% of cluster ingress share.

### Chaos Game-Day Invariants (`cmd/chaos-runner`)

After injecting 300 ms `tc netem` jitter + 5% packet loss, killing 1 Redpanda broker pod mid-burst, and saturating PostgreSQL connections:

1. **Zero Data Loss:** `count(gateway_200_acked_unique_keys) == count(VALIDATED) + count(NEEDS_REVIEW) + count(QUARANTINED)`.
2. **Zero Duplicate Writes:** `count(distinct doc_id in extraction_results) == count(rows in extraction_results)`.
3. **Tail-Latency & OOM Protection:** Gateway pod restart count `== 0` (`OOMKilled == 0`); excess load shed via `429`/`RESOURCE_EXHAUSTED`.
4. **Output:** Automated Markdown Incident Postmortem with fault timeline, Grafana metric snapshots, invariant table, and measured MTTR.
5. **Phase 0 Bootstrap Commands (Ready to Run on Ubuntu)**: Run these once to create the repo layout and verify your 3-node `k3d` + Cilium eBPF cluster before wiring OpenTofu and Phase 1 Go code:
    ```bash
    mkdir -p riftplane/{docs/adr,proto/riftplane/v1,migrations,cmd/{gateway,relay,operator,riftctl,chaos-runner},internal/{aimd,storage,outbox,telemetry},workers/extractor/{src/{parsers,validators},tests},tools/synthgen,infra/tofu,deploy/helm/riftplane}
    cd riftplane
    git init
    go mod init github.com/r3yc0n1c/riftplane
    
    # 3-node k3d cluster with Flannel, Traefik, ServiceLB, and kube-proxy disabled for Cilium eBPF
    k3d cluster create riftplane \
      --servers 1 --agents 2 \
      --k3s-arg "--flannel-backend=none@server:*" \
      --k3s-arg "--disable-network-policy@server:*" \
      --k3s-arg "--disable=traefik@server:*" \
      --k3s-arg "--disable=servicelb@server:*" \
      --k3s-arg "--disable-kube-proxy@server:*" \
      --port "8080:80@loadbalancer" \
      --port "9090:9090@loadbalancer"
    
    # Install Cilium eBPF with kube-proxy replacement + Hubble observability
    cilium install \
      --set kubeProxyReplacement=true \
      --set hubble.enabled=true \
      --set hubble.relay.enabled=true \
      --set hubble.ui.enabled=true
    
    cilium status --wait
    ```
