# RiftPlane — Project State

- **Current Phase:** Phase 0 / Phase 1
- **Active Ticket:** `RP-101` (next: `RP-001`)
- **Last Verified Commit:** `none`

## Completed Tickets
| Ticket | Date | Verification Output | Notes / Metrics |
| :--- | :--- | :--- | :--- |
| `RP-005` | 2026-12-10 | `make proto` x2 + `git diff --exit-code` pass | `buf lint` clean; Go in `gen/go/`, Python in `workers/extractor/src/gen/` |

## Measured Empirical Constants (Fill During Prototyping)
- Baseline 3-node `k3d` + Cilium RAM: `TBD`
- Full local stack RAM (Phase 0–1): `TBD`
- Observed Gateway $RTT_{\min}$ (local MinIO + Postgres): `TBD`
- Tuned AIMD `min_limit` / `max_limit`: `4 / 128 (initial default)`
- Peak Gateway RSS under 10x burst: `TBD`

## Open Escalations (Bring Back to Architect Chat)
- *(Log any spec contradiction, failing invariant, or architecture question here before editing SPEC.md.)*