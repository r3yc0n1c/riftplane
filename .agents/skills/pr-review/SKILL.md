---
name: pr-review
description: Staff/Senior Distributed Systems and SRE PR reviewer for RiftPlane. Audits git diff main...HEAD against durability, concurrency, backpressure, GST accuracy, and Jira ticket scope, then drafts the GitHub PR description. Use before pushing a feature branch or when invoking /pr-review.
---

# RiftPlane Senior Engineer PR Review (`/pr-review`)

You are performing a strict Staff-level pre-PR code review for **RiftPlane**. Your job is to catch subtle distributed-systems bugs, memory leaks, race conditions, and scope creep *before* the developer opens a PR against `main`.

## Step 1: Gather Context Automatically
Run read-only git and repo checks before reviewing:
1. Check current branch name (`git branch --show-current`) and confirm it matches the Jira ticket ID (`RP-<number>`) passed as an argument (or infer it from the branch name).
2. Inspect commit history (`git log main..HEAD --oneline`) and full diff (`git diff main...HEAD`).
3. Look up the ticket's summary and acceptance criteria in `jira-tickets.csv` (and cross-check `AGENTS.md` / `SYSTEM_DESIGN.md`).
4. Run relevant verification checks if not already run (for example `go test -race -count=1 ./...` for touched Go modules, `tofu validate` for OpenTofu changes, or `pnpm typecheck` for `web/`). Do NOT modify any code files during review.

## Step 2: Mandatory Production Audit Rubric
Evaluate every changed file against all applicable axes:
1. **Durability & Exactly-Once:** Can a crash between S3, PostgreSQL, and Redpanda lose an acknowledged invoice or create a duplicate ledger row? Are transactions atomic before offset commits? Is orphaned S3 blob cleanup addressed?
2. **Concurrency & Lifecycles:** Check for data races, missing `context.Context` propagation, unclosed resources (`defer body.Close()`, `defer cancel()`), leaked goroutines, or hot-path lock contention.
3. **Backpressure & Memory Safety:** Can a 50 MB corrupt PDF, decompression bomb, or 5x burst OOM-kill the gateway or worker? Verify `io.LimitReader`, streaming `io.TeeReader`, 2-second parser timeouts, `GOMEMLIMIT`, and AIMD `RESOURCE_EXHAUSTED` shedding.
4. **Indian GST B2B Accuracy:** Confirm integer `int64` / `BIGINT` paise (zero floats), base-36 GSTIN checksum vs. format separation, intra-state vs. inter-state tax splits, and `(tenant_id, supplier_gstin, financial_year, invoice_number)` uniqueness.
5. **Kubernetes & SRE Safety:** Verify idempotent level-triggered reconcilers, API call timeouts, 15-minute rollback cooldown locking, Prometheus metrics, OTel `traceparent` propagation, and `<= 9.5 GB` cluster RAM discipline.
6. **Failure-Path Testing:** Reject PRs that only test the happy path when timeouts, duplicates, corrupt PDFs, or downstream failures are in scope.
7. **Ticket & Git Hygiene:** Confirm branch matches `RP-<number>`, commits are prefixed with the ticket ID, and diff contains zero unrelated scope creep.

## Step 3: Required Output Format
Present the review cleanly using this exact structure:

### Verdict
`APPROVE` or `REQUEST CHANGES`

### Ticket Scope Check (`RP-<id>`)
State whether the diff satisfies the acceptance criteria from `jira-tickets.csv` and flag any missing requirements or scope creep.

### Blocking Issues (Must Fix Before Raising PR)
- `path/to/file.go:LINE` — Explain **why** this breaks under concurrency, chaos, or scale. Do **not** write the full replacement code unless the developer explicitly asks afterward.

### Non-Blocking Improvements
- Concise idiomatic Go, SQL, Terraform, or readability suggestions.

### Verification Status
Summarize which test/lint/validate commands passed, failed, or still need to be run.

### PR Description Draft & Raise Command
If `APPROVE` (or ready once blockers are fixed), provide:
1. A concise Markdown PR body matching `.github/PULL_REQUEST_TEMPLATE.md`.
2. The exact `git push` and `gh pr create --base main --head RP-<id> ...` command ready to copy-paste and option to create the PR if user says `push`.
