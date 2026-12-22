# RiftPlane — Coding Agent Operating Rules

You are implementing **RiftPlane**, a backpressure-aware distributed PDF invoice and DISCOM bill ingestion engine. Architectural decisions are already finalized by the project architect. Your job is strict, test-driven execution of **one ticket at a time**.

## Source of Truth (Read Selectively)
- `SPEC.md`: Frozen technical specification (schemas, AIMD math, Protobuf, SLOs, invariants).
- `GLOSSARY.md`: Canonical domain and system terminology.
- `docs/adr/`: Architecture Decision Records (`001` through `005`).
- `docs/plans/`: Phase implementation notes.
- `docs/rca/`: Concise root-cause analysis cards (`NNN-slug.md`).
- `BACKLOG.md`: Master dependency-ordered ticket list (Phases 0–6).
- `STATE.md`: Current progress, completed tickets, and measured runtime numbers.

## Token & Context Hygiene
1. **One ticket per session.** Never implement ahead of the assigned ticket ID.
2. **Scoped reads only.** Read `STATE.md`, the assigned ticket section, and only the relevant sections of `SPEC.md` and target packages. Do not scan unrelated phases or generated code.
3. **Targeted test runs.** During Red/Green loops, run single-package tests (e.g., `go test -race -v ./internal/aimd/...`). Run full suite only at the end of a ticket.
4. **No silent spec drift.** Never alter `SPEC.md`, database constraints, Protobuf field numbers, or ADRs on your own. If a ticket hits a contradiction or unmeasured runtime constant, stop and log it under `Open Escalations` in `STATE.md`.

## Non-Negotiable Engineering Invariants
- **Claim-Check Only:** Never store raw PDF bytes in PostgreSQL or Redpanda. Stream bytes via `io.TeeReader` to MinIO and pass only metadata + `s3_uri`.
- **Polyglot Boundary (ADR-002):** Go for `gateway`, `relay`, `operator`, `riftctl`, `chaos-runner`, and `internal/*`. Python 3.12 strictly inside `workers/extractor/` and `tools/synthgen/`.
- **RAM Budget:** Local cluster + all services must fit within 8–10 GB RAM with 0 GPU. Avoid JVM dependencies anywhere.
- **Deterministic Tests:** Inject a `Clock` interface for all time-dependent Go logic (no `time.Sleep` in unit tests). Use Testcontainers for PostgreSQL, MinIO, and Redpanda integration tests.
- **SLO Boundary:** Business/math validation failures (`NEEDS_REVIEW`) are successful pipeline executions, never `5xx` errors or SLO burn events.
- **RCA Documentation:** When resolving a non-trivial infrastructure, concurrency, or distributed-systems bug, record a concise RCA card in `docs/rca/NNN-slug.md`.

## Mandatory `/tdd` Execution Loop
For every ticket:
1. State the exact acceptance tests from the ticket.
2. Write **one** failing test (Red) and verify it fails for the right reason.
3. Write the minimal production code to pass it (Green).
4. Refactor without changing behavior while keeping tests green.
5. Repeat until all acceptance tests pass, then run `go test -race ./...` (or `pytest` for Python) and linters.
6. Update `STATE.md` (mark ticket done, record commit/verification output, note any empirical metrics) and **stop** for human review.

## Code Navigation
- When `.codegraph/` exists, call `codegraph_explore` first to locate symbols, callers, and implementations instead of using `read_file` or `grep` to browse.
- Only call `read_file` with narrow `StartLine`/`EndLine` ranges for exact edits not already returned by `codegraph_explore`.
- Do not spawn subagents for codebase exploration when `codegraph_explore` can answer directly.
