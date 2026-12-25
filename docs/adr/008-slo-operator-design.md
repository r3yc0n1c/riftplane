# ADR-008: Lean Go K8s SLO Operator (`PipelineSLO`), Argo CD Rollback & Live Tenant Throttling
- **Status:** Accepted
- **Context:** Phase 5 automates SLO protection using Google SRE Workbook multi-window, multi-burn-rate alerts without introducing heavy operator frameworks, nested `go.mod` trees, or external Argo CD API tokens.
- **Decision:**
  1. **Single-Module Operator Layout:** Keep `api/v1alpha1/`, `internal/slo/`, and `cmd/operator/` inside the root `github.com/r3yc0n1c/riftplane` Go module using `sigs.k8s.io/controller-runtime` directly (matching the repo's Go version—e.g., `v0.23.x` for Go 1.25 or `v0.24.x` for Go 1.26) and `controller-gen` for deepcopy + CRD YAML generation. Budget: `memory: 128Mi`, `cpu: 200m`, `GOMEMLIMIT=96MiB`, single replica (`--leader-elect=false` locally).
  2. **`PipelineSLO` CRD (`riftplane.io/v1alpha1`, namespaced):**
     - `spec.availabilityTarget` (string, default `"0.995"`, error budget $1 - 0.995 = 0.005$)
     - `spec.fastLaneP99Ms` (int, default `1500`)
     - `spec.prometheusURL` (string, e.g., `http://prometheus:9090`)
     - `spec.evaluationIntervalSeconds` (int, default `30`; proof override `10`)
     - `spec.argoAppRef` (`name`, `namespace` default `"argocd"`)
     - `spec.throttleConfigMapRef` (`name` default `"riftplane-tenant-throttles"`, `namespace` default `"riftplane"`)
     - `spec.burnRateWindows`:
       - `critical`: `{ shortWindow: "5m", longWindow: "1h", burnRate: "14.4" }` (2% of 30d budget in 1h; for `0.995`, threshold ratio = $14.4 \times 0.005 = 0.072$ across both windows)
       - `warning`: `{ shortWindow: "30m", longWindow: "6h", burnRate: "6.0" }` (5% of 30d budget in 6h; for `0.995`, threshold ratio = $6.0 \times 0.005 = 0.030$ across both windows)
       - Configurable so `RP-504` demo/chaos runs can shorten windows (e.g., `30s`/`2m`) without waiting an hour.
     - `spec.tenantThrottle`:
       - `minTrafficShare` (string, default `"0.50"`)
       - `maxInflight` (int, default `4`)
       - `minSamples` (int, default `20` — suppresses false breaches under tiny sample counts)
     - `status`: `phase` (`Healthy`, `Warning`, `Critical`, `RolledBack`), `lastEvaluatedAt`, `criticalBurnShort`, `criticalBurnLong`, `warningBurnShort`, `warningBurnLong`, `fastLaneP99Ms`, `rolledBackFromRevision`, `rolledBackToRevision`, `throttledTenants`, `conditions`.
  3. **Strict SLO Error Boundary (Matches SPEC.md §6):**
     - **Excluded from error numerator:** HTTP `429` / gRPC `RESOURCE_EXHAUSTED` AIMD load shedding, domain validation mismatches (`NEEDS_REVIEW`), and valid `POISON_PILL` quarantines.
     - **Included in error numerator:** Gateway `5xx`/internal failures, outbox publish errors, and worker `TRANSIENT_EXHAUSTED` errors. (Exact worker metric names MUST be read from `workers/extractor/src/`—never guessed.)
  4. **GitOps-Safe Argo CD Rollback (`unstructured.Unstructured`, no `argo-cd` Go dep):**
     - Because Argo CD blocks rollback while automated sync is active, rolling back an `argoproj.io/v1alpha1` `Application` requires:
       1. Read `status.history` (`id`, `revision`) to pick `currentRev` (latest) and `prevRev` (immediate prior revision). Guard: if `len(history) < 2` or `status.rolledBackFromRevision == currentRev`, emit a K8s Warning Event and skip (prevents cascading rollback loops).
       2. Patch `spec.syncPolicy.automated.enabled = false` (preserving `prune`/`selfHeal`/`allowEmpty`).
       3. Patch `spec.source.targetRevision = prevRev` and set `operation.sync.revision = prevRev` to trigger immediate sync back to the healthy Git commit.
  5. **Live Gateway Throttle ConfigMap Reload:**
     - Operator writes `riftplane-tenant-throttles` (`data["tenants.json"] = {"<tenant_id>": <max_inflight>}`).
     - `cmd/gateway` watches the **mounted directory** (`/etc/riftplane/throttles`) via `fsnotify` (handling Kubernetes atomic `..data` symlink swaps) plus a 5s fallback sync, calling `limiter.SyncTenantCaps(map[string]int)` so added tenants get capped and removed tenants automatically unthrottle.
- **Consequences:** Keeps `go.mod` lean, enforces real GitOps rollback safety with pure Kubernetes RBAC, and avoids stale single-file ConfigMap watches or false SLO alarms on dirty vendor invoices.