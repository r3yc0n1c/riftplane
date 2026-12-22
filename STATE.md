# RiftPlane — Project State

- **Current Phase:** Phase 2
- **Active Ticket:** `none` (completed: `RP-201`)
- **Last Verified Commit:** `none`

## Completed Tickets
| Ticket | Date | Verification Output | Notes / Metrics |
| :--- | :--- | :--- | :--- |
| `RP-005` | 2026-12-10 | `make proto` x2 + `git diff --exit-code` pass | `buf lint` clean; Go in `gen/go/`, Python in `workers/extractor/src/gen/` |
| `RP-101` | 2026-12-10 | `go test -race -v ./internal/aimd/...` (8/8 passed) | `internal/aimd/limiter.go`: Vegas AIMD (`min=4`, `init=16`, `max=128`, 30s `rttMin` decay, EMA `0.2`, per-tenant caps) |
| `RP-001` | 2026-12-10 | `tofu apply` + `tofu plan -detailed-exitcode` (0), `kubectl get pods -A` (0 kube-proxy/traefik), `make cluster-ram` (~1.55 GiB) | `cilium` + `operator` + `envoy` OK; `hubble-relay`/`hubble-ui` pods created but failing readiness probes in nested `k3d` |
| `RP-002` | 2026-12-18 | `tofu apply` + `tofu plan -detailed-exitcode` (0) in `cluster/` & `gitops/`; `dns-ext` OK; `riftplane-root` `Synced`/`Healthy`; `riftplane-meta` in `riftplane`; `make cluster-ram` (~2.26 GiB) | Root cause of external DNS timeout: CoreDNS upstream `172.18.0.1:53` timed out; fixed via `resolv.conf` (`1.1.1.1`, `8.8.8.8`) + dynamic `k8sServiceHost` + `10.42.0.0/16` pod CIDR |
| `RP-003` | 2026-12-18 | `helm lint` pass; `postgres-0`, `minio-0`, `redpanda-0` `1/1 Running`; `minio-init` & `redpanda-init` `Complete`; `rpk cluster health` Healthy; `rpk topic list` (6/6/6/3); `mc ls local/riftplane-raw` OK; `make cluster-ram` (~2.71 GiB) | Chainguard MinIO (`cgr.dev/chainguard/minio:latest` + `minio-client:latest`); Redpanda `rpk redpanda start` (`--memory 1G --smp 1 --overprovisioned`); `make port-forward` added |
| `RP-004` | 2026-12-18 | `go test -race -v ./migrations/...` (6 passed: `TestUniqueTenantIdempotencyKey`, `TestCheckConstraints` x2, `TestOutboxNotifyTrigger`, `TestGooseDownUpIdempotent`); `make migrate-up` (`OK 001_init.sql`, version 1) | `migrations/001_init.sql` (Goose Up/Down) + `migrations/migrations_test.go` (Testcontainers Postgres 16) |
| `RP-102` | 2026-12-19 | `go test -race -v ./internal/storage/...` (6/6 passed); `BenchmarkUpload_20MiB` `~530 MiB/op` | `internal/storage/claimcheck.go` (`ClaimCheckUploader`, `io.TeeReader`, 25 MiB cap, 128 KiB PDF inspector); `minio-go/v7` `PutObject(-1)` buffers parts in-memory (>2 MiB/op gate) |
| `RP-103` | 2026-12-22 | `go test -race -v ./internal/outbox/...` (6/6 passed, 13s) | `internal/outbox/writer.go`: `Store.CommitIngestedDocument` + `CheckIdempotency` (Tier-1 `ON CONFLICT DO NOTHING` + re-select, Tier-2 `(tenant_id, sha256)` dedup, `LanePoisonEncrypted` quarantine, W3C `traceparent` in `outbox_events.trace_context`) |
| `RP-104` | 2026-12-22 | `go test -race -v ./cmd/gateway/...` (4/4 passed) | `cmd/gateway/server.go` + `main.go` + `server_test.go`: `IngestDocument` strict order (metadata validation -> AIMD pre-body shedding w/ `retry-after-ms` trailer -> Tier-1 pre-upload check -> `io.Pipe()` streaming to `ClaimCheckUploader` -> `outbox.Store` commit + classified AIMD release), `grpc.health.v1`, `MaxRecvMsgSize=4 MiB`, graceful `SIGTERM`/`SIGINT` shutdown |
| `RP-105` | 2026-12-22 | `go test -race -count=1 ./...` (39/39 passed in 7 packages) | `internal/telemetry/metrics.go` + `metrics_test.go` (6 Prometheus families, buckets, documented `code` labels); `internal/aimd/limiter.go` (`RTTGradient()`); `cmd/gateway/http.go` + `server.go` + `main.go` + `http_test.go` + `server_test.go` + `integration_test.go` (shared metrics hooks on gRPC + HTTP `POST /v1/documents`, `/healthz`, `/readyz`, `/metrics`, live Testcontainers Postgres 16 + MinIO e2e) |
| `RP-106` | 2026-12-23 | `go test -race -count=1 ./...` (40/40 passed in 7 packages); `./tools/loadtest/run_phase1_proof.sh` (live `k3d`): `accepted=5863`, `shed_429=1916`, `unexpected_errors=0`, `DB rows=5863`, `restarts=0`, `peak_rss_mib=77.15` | `Dockerfile.gateway`, `deploy/helm/riftplane/templates/gateway.yaml` (`256Mi`/`500m`, `GOMEMLIMIT=200MiB`), `internal/storage/claimcheck.go` (`PartSize: 5 MiB`, `NumThreads: 1`), `internal/aimd/limiter_test.go` (`TestRecoveryFromMinLimit`), `cmd/gateway/main.go` (`collectors.NewProcessCollector`), `tools/loadtest/phase1_burst.js` (`summaryTrendStats` + `p(99)`) + `run_phase1_proof.sh` (`process_resident_memory_bytes`, `--user`). |
| `RP-201` | 2026-12-23 | `go test -race -count=3 -run TestRelay_ListenWakeup ./internal/outbox/...` (3/3 passed, 22s); `go test -race -count=1 ./internal/outbox/... ./cmd/relay/...` (10/10 passed, 37s) | `internal/outbox/relay.go` (`NewKgoProducer` idempotent/`acks=all`/zstd, `LISTEN outbox_wakeup` + 250ms fallback, `Clock`, `FOR UPDATE SKIP LOCKED LIMIT 100`, `ProduceSync`, rollback + exp backoff, `context.WithoutCancel` graceful drain), `cmd/relay/main.go` (`SIGTERM`/`SIGINT`, `/healthz`, `/readyz`), `Dockerfile.relay` (distroless, `GOMEMLIMIT=96MiB`), `internal/outbox/relay_test.go` (`kgo.ConsumePartitions`, `< 1s` publish latency, `< 3s` e2e receipt with `10s` fallback) |

## Measured Empirical Constants (Fill During Prototyping)
- Baseline 3-node `k3d` + Cilium RAM: `~1.55 GiB` (`server-0`: 708.6 MiB, `agent-0`: 422.2 MiB, `agent-1`: 392 MiB, `serverlb`: 31.39 MiB)
- Baseline + Argo CD (`RP-002`) RAM: `~2.26 GiB` (`server-0`: 1.151 GiB, `agent-0`: 519.8 MiB, `agent-1`: 575.7 MiB, `serverlb`: 10.55 MiB)
- Baseline + Argo CD + Stateful Core (`RP-003`) RAM: `~2.71 GiB` (`server-0`: 1.443 GiB, `agent-0`: 676.3 MiB, `agent-1`: 583.8 MiB, `serverlb`: 10.56 MiB)
- Full local stack RAM (Phase 0–1): `~2.92 GiB` (`server-0`: 1.244 GiB, `agent-0`: 1.094 GiB, `agent-1`: 552.6 MiB, `serverlb`: 24.58 MiB)
- Observed Gateway $RTT_{\min}$ (local MinIO + Postgres): `~70.44 ms avg / 140.25 ms p95 under burst (summaryTrendStats p(99) added after run)`
- Tuned AIMD `min_limit` / `max_limit`: `4 / 128 (observed 16->7 warmup, 4->5->6->12->13->10->9->11 spike, 4 cooldown)`
- Peak Gateway RSS under 10x burst: `77.15 MiB (process_resident_memory_bytes; 0 OOMKills, restarts=0, limit 256Mi)`

## Open Escalations (Bring Back to Architect Chat)
- *(Log any spec contradiction, failing invariant, or architecture question here before editing SPEC.md.)*
- **RP-102 Benchmark Gate:** `BenchmarkUpload_20MiB` allocates `~530 MiB/op` (`555,601,448 B/op`) because `minio-go/v7` `PutObject` with unknown size (`-1`) buffers multipart chunks in memory (minimum S3 part size is 5 MiB, exceeding the 2 MiB/op gate).