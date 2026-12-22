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
2. **Scoped reads only.** Read `STATE.md`, the assigned ticket in `BACKLOG.md`, and only the relevant sections of `SPEC.md`. For Go/Python source code, query `codegraph_explore` instead of browsing directories or grepping across packages. Never scan unrelated phases or generated Protobuf code (`gen/go/`, `workers/extractor/src/gen/`).
3. **Targeted test runs.** During Red/Green loops, run single-package tests (e.g., `go test -race -v ./internal/aimd/...`). Run the full suite only at the end of a ticket.
4. **No silent spec drift.** Never alter `SPEC.md`, database constraints, Protobuf field numbers, or ADRs on your own. If a ticket hits a contradiction or unmeasured runtime constant, stop and log it under `Open Escalations` in `STATE.md`.

## Non-Negotiable Engineering Invariants
- **Claim-Check Only:** Never store raw PDF bytes in PostgreSQL or Redpanda. Stream bytes via `io.TeeReader` to MinIO and pass only metadata + `s3_uri`.
- **Polyglot Boundary (ADR-002):** Go for `gateway`, `relay`, `operator`, `riftctl`, `chaos-runner`, and `internal/*`. Python 3.12 strictly inside `workers/extractor/` and `tools/synthgen/`.
- **RAM Budget:** Local cluster + all services must fit within 8–10 GB RAM with 0 GPU. Avoid JVM dependencies anywhere.
- **Deterministic Tests:** Inject a `Clock` interface for all time-dependent Go logic (no `time.Sleep` in unit tests). Use Testcontainers for PostgreSQL, MinIO, and Redpanda integration tests.
- **SLO Boundary:** Business/math validation failures (`NEEDS_REVIEW`) are successful pipeline executions, never `5xx` errors or SLO burn events.
- **RCA Documentation:** When resolving a non-trivial infrastructure, concurrency, or distributed-systems bug, record a concise RCA card in `docs/rca/NNN-slug.md`.
- **Local Index Hygiene:** Never commit `.codegraph/` to Git.

## Code Navigation (CodeGraph)
- **Graph first:** When `.codegraph/` exists, call `codegraph_explore` first to locate Go/Python symbols, callers, callees, call flows, and change blast radius instead of using `read_file`, `find`, or `grep` to browse.
- **Query with concrete symbols:** Pass qualified symbol names or flow targets (e.g., `Limiter.Acquire`, `Store.CommitIngestedDocument`, `ClaimCheckUploader`) rather than broad directory questions.
- **Treat output as Read-equivalent:** `codegraph_explore` returns verbatim line-numbered source plus caller/callee trails. Do not re-read returned files; only call `read_file` with narrow `StartLine`/`EndLine` ranges for exact edits outside the returned lines.
- **Check impact before refactoring:** Before changing any shared Go interface, Protobuf consumer, or Python validator signature, run `codegraph_explore` on the symbol to inspect callers and test coverage.
- **Non-code files:** Read Markdown docs (`SPEC.md`, `STATE.md`, `docs/`), SQL migrations (`migrations/`), OpenTofu (`.tf`), and Helm/YAML (`deploy/`) directly with scoped reads—do not waste graph queries on config or docs.
- **No subagent browsing:** Do not spawn subagents for codebase exploration when `codegraph_explore` can answer directly.
- **Index lifecycle is human-owned:** Never run `codegraph init` autonomously. If CodeGraph reports an unindexed project or an outdated index version, pause and ask the user before running `codegraph index`.

## Mandatory `/tdd` Execution Loop
For every ticket:
1. State the exact acceptance tests from the ticket, and query `codegraph_explore` once for any existing symbols/callers the ticket integrates with.
2. Write **one** failing test (Red) and verify it fails for the right reason.
3. Write the minimal production code to pass it (Green).
4. Refactor without changing behavior (checking callers via `codegraph_explore` if touching shared packages) while keeping tests green.
5. Repeat until all acceptance tests pass, then run `go test -race ./...` (or `pytest` for Python) and linters.
6. Update `STATE.md` (mark ticket done, record commit/verification output, note any empirical metrics) and **stop** for human review.