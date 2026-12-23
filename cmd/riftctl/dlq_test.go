package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/r3yc0n1c/riftplane/internal/dlq"
)

func setupTestDB(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()

	pgContainer, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("riftplane"),
		postgres.WithUsername("riftplane"),
		postgres.WithPassword("riftplane"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}
	t.Cleanup(func() {
		if err := pgContainer.Terminate(context.Background()); err != nil {
			t.Logf("terminate postgres container: %v", err)
		}
	})

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}

	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	db := stdlib.OpenDBFromPool(pool)
	t.Cleanup(func() { _ = db.Close() })

	if err := goose.SetDialect("postgres"); err != nil {
		t.Fatalf("goose.SetDialect: %v", err)
	}
	if err := goose.Up(db, "../../migrations"); err != nil {
		t.Fatalf("goose.Up: %v", err)
	}

	return pool, connStr
}

func seedDoc(t *testing.T, pool *pgxpool.Pool, tenantID, docType, status string, epoch int) uuid.UUID {
	t.Helper()
	docID := uuid.New()
	_, err := pool.Exec(context.Background(), `
		INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status, attempt_epoch)
		VALUES ($1, $2, $3, $4, repeat('a', 64), $5, $6, $7)
	`, docID, tenantID, "idem-"+docID.String(), docType, "s3://riftplane-raw/"+docID.String()+".pdf", status, epoch)
	if err != nil {
		t.Fatalf("seed document: %v", err)
	}
	return docID
}

func TestDLQList_FiltersPendingTenantAndFailureClass(t *testing.T) {
	pool, connStr := setupTestDB(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	d1 := seedDoc(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)
	d2 := seedDoc(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)
	d3 := seedDoc(t, pool, "tenant-b", "DISCOM_BILL", "INGESTED", 1)
	d4 := seedDoc(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)

	mustQuarantine := func(docID uuid.UUID, tenant, class, reason string) {
		t.Helper()
		if err := store.QuarantineDocument(ctx, dlq.QuarantineParams{
			DocID:        docID,
			TenantID:     tenant,
			AttemptEpoch: 1,
			FailureClass: class,
			ErrorReason:  reason,
			SourceTopic:  dlq.TopicIngestedFast,
			S3URI:        "s3://riftplane-raw/" + docID.String() + ".pdf",
		}); err != nil {
			t.Fatalf("QuarantineDocument: %v", err)
		}
	}

	mustQuarantine(d1, "tenant-a", dlq.FailurePoisonPill, "corrupt xref")
	mustQuarantine(d2, "tenant-a", dlq.FailureTransientExhausted, "minio timeout")
	mustQuarantine(d3, "tenant-b", dlq.FailurePoisonPill, "bad font")
	mustQuarantine(d4, "tenant-a", dlq.FailurePoisonPill, "encrypted")

	// Mark d4 as already replayed.
	if _, err := store.ReplayDocument(ctx, d4, dlq.TopicIngestedFast); err != nil {
		t.Fatalf("ReplayDocument d4: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{
		"--database-url", connStr,
		"dlq", "list",
		"--tenant", "tenant-a",
		"--failure-class", dlq.FailurePoisonPill,
		"--pending-only",
		"--json",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, stderr.String())
	}

	var records []dlq.DLQRecord
	if err := json.Unmarshal(stdout.Bytes(), &records); err != nil {
		t.Fatalf("unmarshal json: %v (raw: %s)", err, stdout.String())
	}
	if len(records) != 1 || records[0].DocID != d1 {
		t.Fatalf("expected only %s, got %+v", d1, records)
	}
}

func TestDLQInspect_ReturnsMetadataAndFailsOnUnknownUUID(t *testing.T) {
	pool, connStr := setupTestDB(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	docID := seedDoc(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)
	if _, err := store.UpsertExtractionResult(ctx, dlq.ExtractionResultParams{
		DocID:          docID,
		TenantID:       "tenant-a",
		AttemptEpoch:   1,
		DetectedType:   "GST_INVOICE",
		ExtractedJSON:  json.RawMessage(`{"total":100}`),
		ViolationCodes: []string{"TOTAL_MISMATCH"},
		ParserVersion:  "v1",
	}); err != nil {
		t.Fatalf("UpsertExtractionResult: %v", err)
	}
	if err := store.QuarantineDocument(ctx, dlq.QuarantineParams{
		DocID:        docID,
		TenantID:     "tenant-a",
		AttemptEpoch: 1,
		FailureClass: dlq.FailureTransientExhausted,
		ErrorReason:  "timeout",
		SourceTopic:  dlq.TopicIngestedFast,
		S3URI:        "s3://riftplane-raw/" + docID.String() + ".pdf",
	}); err != nil {
		t.Fatalf("QuarantineDocument: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"--database-url", connStr, "dlq", "inspect", docID.String()}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, stderr.String())
	}
	out := stdout.String()
	for _, want := range []string{
		docID.String(),
		"attempt_epoch: 1",
		"s3_uri: s3://riftplane-raw/" + docID.String() + ".pdf",
		"sha256: ",
		"TOTAL_MISMATCH",
	} {
		if !bytes.Contains([]byte(out), []byte(want)) {
			t.Fatalf("inspect output missing %q:\n%s", want, out)
		}
	}

	stdout.Reset()
	stderr.Reset()
	code = run(ctx, []string{"--database-url", connStr, "dlq", "inspect", uuid.New().String()}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("expected non-zero exit on unknown UUID")
	}
}

func TestDLQReplay_TenantDryRunDoesNotMutateDB(t *testing.T) {
	pool, connStr := setupTestDB(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	d1 := seedDoc(t, pool, "tenant-x", "GST_INVOICE", "INGESTED", 1)
	d2 := seedDoc(t, pool, "tenant-x", "DISCOM_BILL", "INGESTED", 1)
	for _, id := range []uuid.UUID{d1, d2} {
		if err := store.QuarantineDocument(ctx, dlq.QuarantineParams{
			DocID:        id,
			TenantID:     "tenant-x",
			AttemptEpoch: 1,
			FailureClass: dlq.FailureTransientExhausted,
			ErrorReason:  "retry limit",
			SourceTopic:  dlq.TopicIngestedFast,
			S3URI:        "s3://riftplane-raw/" + id.String() + ".pdf",
		}); err != nil {
			t.Fatalf("QuarantineDocument: %v", err)
		}
	}

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"--database-url", connStr, "dlq", "replay", "--tenant", "tenant-x", "--dry-run"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, stderr.String())
	}
	if !bytes.Contains(stdout.Bytes(), []byte("2 document(s)")) {
		t.Fatalf("expected target count 2 in output, got: %s", stdout.String())
	}

	var pending int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM dlq_records WHERE tenant_id = 'tenant-x' AND replayed_at IS NULL`).Scan(&pending); err != nil {
		t.Fatalf("query pending: %v", err)
	}
	if pending != 2 {
		t.Fatalf("expected 2 pending rows unchanged, got %d", pending)
	}
}

func TestDLQReplay_SingleDocOCRBumpsEpochAndEnqueuesOutbox(t *testing.T) {
	pool, connStr := setupTestDB(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	docID := seedDoc(t, pool, "tenant-a", "DISCOM_BILL", "INGESTED", 1)
	if err := store.QuarantineDocument(ctx, dlq.QuarantineParams{
		DocID:        docID,
		TenantID:     "tenant-a",
		AttemptEpoch: 1,
		FailureClass: dlq.FailurePoisonPill,
		ErrorReason:  "no embedded text",
		SourceTopic:  dlq.TopicIngestedFast,
		S3URI:        "s3://riftplane-raw/" + docID.String() + ".pdf",
	}); err != nil {
		t.Fatalf("QuarantineDocument: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"--database-url", connStr, "dlq", "replay", docID.String(), "--lane", "ocr"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr: %s)", code, stderr.String())
	}

	var epoch int
	var status string
	if err := pool.QueryRow(ctx, `SELECT attempt_epoch, status FROM documents WHERE doc_id = $1`, docID).Scan(&epoch, &status); err != nil {
		t.Fatalf("query document: %v", err)
	}
	if epoch != 2 || status != "INGESTED" {
		t.Fatalf("expected epoch=2 status=INGESTED, got epoch=%d status=%s", epoch, status)
	}

	var topic string
	var outboxEpoch int
	if err := pool.QueryRow(ctx, `
		SELECT topic, attempt_epoch FROM outbox_events
		WHERE doc_id = $1 AND topic = $2
	`, docID, dlq.TopicIngestedOCR).Scan(&topic, &outboxEpoch); err != nil {
		t.Fatalf("query outbox_events: %v", err)
	}
	if topic != dlq.TopicIngestedOCR || outboxEpoch != 2 {
		t.Fatalf("expected topic=%s epoch=2, got topic=%s epoch=%d", dlq.TopicIngestedOCR, topic, outboxEpoch)
	}
}
