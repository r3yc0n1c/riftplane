package dlq_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/protobuf/proto"

	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
	"github.com/r3yc0n1c/riftplane/internal/dlq"
)

func setupPostgres(t *testing.T) *pgxpool.Pool {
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

	return pool
}

func seedDocument(t *testing.T, pool *pgxpool.Pool, tenantID, docType, status string, epoch int) uuid.UUID {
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

func TestQuarantineDocument(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	docID := seedDocument(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)

	err := store.QuarantineDocument(ctx, dlq.QuarantineParams{
		DocID:        docID,
		TenantID:     "tenant-a",
		AttemptEpoch: 1,
		FailureClass: dlq.FailurePoisonPill,
		ErrorReason:  "corrupt XRef table",
		SourceTopic:  "docs.ingested.fast",
		S3URI:        "s3://riftplane-raw/" + docID.String() + ".pdf",
	})
	if err != nil {
		t.Fatalf("QuarantineDocument: %v", err)
	}

	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM documents WHERE doc_id = $1`, docID).Scan(&status); err != nil {
		t.Fatalf("query document status: %v", err)
	}
	if status != "QUARANTINED" {
		t.Fatalf("expected status QUARANTINED, got %q", status)
	}

	var failureClass, errorReason, sourceTopic string
	var attemptEpoch int
	if err := pool.QueryRow(ctx, `
		SELECT failure_class, error_reason, source_topic, attempt_epoch
		FROM dlq_records WHERE doc_id = $1
	`, docID).Scan(&failureClass, &errorReason, &sourceTopic, &attemptEpoch); err != nil {
		t.Fatalf("query dlq_records: %v", err)
	}
	if failureClass != dlq.FailurePoisonPill || errorReason != "corrupt XRef table" || sourceTopic != "docs.ingested.fast" || attemptEpoch != 1 {
		t.Fatalf("unexpected dlq_record: class=%q reason=%q topic=%q epoch=%d", failureClass, errorReason, sourceTopic, attemptEpoch)
	}

	var topic, partitionKey string
	var payload []byte
	if err := pool.QueryRow(ctx, `
		SELECT topic, partition_key, payload
		FROM outbox_events WHERE doc_id = $1
	`, docID).Scan(&topic, &partitionKey, &payload); err != nil {
		t.Fatalf("query outbox_events: %v", err)
	}
	if topic != "docs.dlq" || partitionKey != "tenant-a" {
		t.Fatalf("unexpected outbox row: topic=%q partition_key=%q", topic, partitionKey)
	}

	var evt riftplanev1.DocumentDLQEvent
	if err := proto.Unmarshal(payload, &evt); err != nil {
		t.Fatalf("unmarshal DocumentDLQEvent: %v", err)
	}
	if evt.GetDocId() != docID.String() || evt.GetErrorCode() != dlq.FailurePoisonPill || evt.GetAttemptEpoch() != 1 {
		t.Fatalf("unexpected DocumentDLQEvent: %+v", &evt)
	}
}

func TestUpsertExtractionResultEpochFencing(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	docID := seedDocument(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)

	fenced, err := store.UpsertExtractionResult(ctx, dlq.ExtractionResultParams{
		DocID:          docID,
		TenantID:       "tenant-a",
		AttemptEpoch:   1,
		DetectedType:   "GST_INVOICE",
		ExtractedJSON:  json.RawMessage(`{"total":100}`),
		ViolationCodes: nil,
		ParserVersion:  "v1",
	})
	if err != nil || fenced {
		t.Fatalf("epoch 1 upsert: fenced=%v err=%v", fenced, err)
	}

	if _, err := pool.Exec(ctx, `UPDATE documents SET attempt_epoch = 2, status = 'INGESTED' WHERE doc_id = $1`, docID); err != nil {
		t.Fatalf("bump epoch: %v", err)
	}

	fenced, err = store.UpsertExtractionResult(ctx, dlq.ExtractionResultParams{
		DocID:          docID,
		TenantID:       "tenant-a",
		AttemptEpoch:   2,
		DetectedType:   "GST_INVOICE",
		ExtractedJSON:  json.RawMessage(`{"total":200}`),
		ViolationCodes: nil,
		ParserVersion:  "v2",
	})
	if err != nil || fenced {
		t.Fatalf("epoch 2 upsert: fenced=%v err=%v", fenced, err)
	}

	// Stale zombie epoch 1 write must be rejected.
	fenced, err = store.UpsertExtractionResult(ctx, dlq.ExtractionResultParams{
		DocID:          docID,
		TenantID:       "tenant-a",
		AttemptEpoch:   1,
		DetectedType:   "GST_INVOICE",
		ExtractedJSON:  json.RawMessage(`{"total":999}`),
		ViolationCodes: []string{"STALE_ERR"},
		ParserVersion:  "v1",
	})
	if err != nil || !fenced {
		t.Fatalf("expected fenced=true for stale epoch 1, got fenced=%v err=%v", fenced, err)
	}

	var storedJSON string
	var status string
	if err := pool.QueryRow(ctx, `SELECT extracted_json::text FROM extraction_results WHERE doc_id = $1`, docID).Scan(&storedJSON); err != nil {
		t.Fatalf("query extraction_results: %v", err)
	}
	if storedJSON != `{"total": 200}` && storedJSON != `{"total":200}` {
		t.Fatalf("expected epoch 2 json, got %s", storedJSON)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM documents WHERE doc_id = $1`, docID).Scan(&status); err != nil {
		t.Fatalf("query status: %v", err)
	}
	if status != "VALIDATED" {
		t.Fatalf("expected status VALIDATED untouched, got %q", status)
	}
}

func TestUpsertExtractionResultStatusByViolations(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	docValid := seedDocument(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)
	docReview := seedDocument(t, pool, "tenant-a", "DISCOM_BILL", "INGESTED", 1)

	if _, err := store.UpsertExtractionResult(ctx, dlq.ExtractionResultParams{
		DocID:          docValid,
		TenantID:       "tenant-a",
		AttemptEpoch:   1,
		DetectedType:   "GST_INVOICE",
		ExtractedJSON:  json.RawMessage(`{}`),
		ViolationCodes: []string{},
		ParserVersion:  "v1",
	}); err != nil {
		t.Fatalf("upsert valid: %v", err)
	}
	if _, err := store.UpsertExtractionResult(ctx, dlq.ExtractionResultParams{
		DocID:          docReview,
		TenantID:       "tenant-a",
		AttemptEpoch:   1,
		DetectedType:   "DISCOM_BILL",
		ExtractedJSON:  json.RawMessage(`{}`),
		ViolationCodes: []string{"KWH_MISMATCH"},
		ParserVersion:  "v1",
	}); err != nil {
		t.Fatalf("upsert review: %v", err)
	}

	var s1, s2 string
	_ = pool.QueryRow(ctx, `SELECT status FROM documents WHERE doc_id = $1`, docValid).Scan(&s1)
	_ = pool.QueryRow(ctx, `SELECT status FROM documents WHERE doc_id = $1`, docReview).Scan(&s2)
	if s1 != "VALIDATED" || s2 != "NEEDS_REVIEW" {
		t.Fatalf("expected VALIDATED/NEEDS_REVIEW, got %q/%q", s1, s2)
	}
}

func TestReplayDocument(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	docID := seedDocument(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)
	if err := store.QuarantineDocument(ctx, dlq.QuarantineParams{
		DocID:        docID,
		TenantID:     "tenant-a",
		AttemptEpoch: 1,
		FailureClass: dlq.FailureTransientExhausted,
		ErrorReason:  "minio 503",
		SourceTopic:  dlq.TopicIngestedOCR,
		S3URI:        "s3://riftplane-raw/" + docID.String() + ".pdf",
	}); err != nil {
		t.Fatalf("QuarantineDocument: %v", err)
	}

	newEpoch, err := store.ReplayDocument(ctx, docID, dlq.TopicIngestedOCR)
	if err != nil {
		t.Fatalf("ReplayDocument: %v", err)
	}
	if newEpoch != 2 {
		t.Fatalf("expected new epoch 2, got %d", newEpoch)
	}

	var status string
	var epoch int
	if err := pool.QueryRow(ctx, `SELECT status, attempt_epoch FROM documents WHERE doc_id = $1`, docID).Scan(&status, &epoch); err != nil {
		t.Fatalf("query document: %v", err)
	}
	if status != "INGESTED" || epoch != 2 {
		t.Fatalf("expected INGESTED epoch 2, got %q epoch %d", status, epoch)
	}

	var replayedCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM dlq_records WHERE doc_id = $1 AND replayed_at IS NOT NULL`, docID).Scan(&replayedCount); err != nil {
		t.Fatalf("count replayed: %v", err)
	}
	if replayedCount != 1 {
		t.Fatalf("expected 1 replayed dlq record, got %d", replayedCount)
	}

	var outboxEpoch int
	var payload []byte
	if err := pool.QueryRow(ctx, `
		SELECT attempt_epoch, payload FROM outbox_events
		WHERE doc_id = $1 AND topic = $2
	`, docID, dlq.TopicIngestedOCR).Scan(&outboxEpoch, &payload); err != nil {
		t.Fatalf("query replay outbox: %v", err)
	}
	if outboxEpoch != 2 {
		t.Fatalf("expected outbox attempt_epoch 2, got %d", outboxEpoch)
	}
	var evt riftplanev1.DocumentIngestedEvent
	if err := proto.Unmarshal(payload, &evt); err != nil {
		t.Fatalf("unmarshal DocumentIngestedEvent: %v", err)
	}
	if evt.GetAttemptEpoch() != 2 || evt.GetAssignedLane() != "ocr" {
		t.Fatalf("unexpected DocumentIngestedEvent: %+v", &evt)
	}
}

func TestReplayDocumentConcurrencyGuard(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	docID := seedDocument(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)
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

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = store.ReplayDocument(ctx, docID, dlq.TopicIngestedFast)
		}(i)
	}
	wg.Wait()

	var okCount, notReplayableCount int
	for _, err := range errs {
		switch {
		case err == nil:
			okCount++
		case errors.Is(err, dlq.ErrNotReplayable):
			notReplayableCount++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if okCount != 1 || notReplayableCount != 1 {
		t.Fatalf("expected 1 ok and 1 ErrNotReplayable, got ok=%d notReplayable=%d", okCount, notReplayableCount)
	}

	var outboxCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE doc_id = $1 AND topic = $2`, docID, dlq.TopicIngestedFast).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("expected exactly 1 replay outbox row, got %d", outboxCount)
	}
}

func TestListAndInspectDLQ(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()
	store := dlq.NewStore(pool)

	d1 := seedDocument(t, pool, "tenant-a", "GST_INVOICE", "INGESTED", 1)
	d2 := seedDocument(t, pool, "tenant-b", "DISCOM_BILL", "INGESTED", 1)

	if err := store.QuarantineDocument(ctx, dlq.QuarantineParams{
		DocID: d1, TenantID: "tenant-a", AttemptEpoch: 1,
		FailureClass: dlq.FailurePoisonPill, ErrorReason: "encrypted", SourceTopic: dlq.TopicDLQ, S3URI: "s3://a",
	}); err != nil {
		t.Fatalf("quarantine d1: %v", err)
	}
	if err := store.QuarantineDocument(ctx, dlq.QuarantineParams{
		DocID: d2, TenantID: "tenant-b", AttemptEpoch: 1,
		FailureClass: dlq.FailureTransientExhausted, ErrorReason: "503", SourceTopic: dlq.TopicIngestedOCR, S3URI: "s3://b",
	}); err != nil {
		t.Fatalf("quarantine d2: %v", err)
	}
	if _, err := store.ReplayDocument(ctx, d2, dlq.TopicIngestedOCR); err != nil {
		t.Fatalf("replay d2: %v", err)
	}

	pending, err := store.ListDLQ(ctx, dlq.DLQFilter{PendingOnly: true})
	if err != nil || len(pending) != 1 || pending[0].DocID != d1 {
		t.Fatalf("PendingOnly filter: len=%d err=%v", len(pending), err)
	}

	byTenant, err := store.ListDLQ(ctx, dlq.DLQFilter{TenantID: "tenant-b"})
	if err != nil || len(byTenant) != 1 || byTenant[0].DocID != d2 {
		t.Fatalf("TenantID filter: len=%d err=%v", len(byTenant), err)
	}

	byClass, err := store.ListDLQ(ctx, dlq.DLQFilter{FailureClass: dlq.FailurePoisonPill})
	if err != nil || len(byClass) != 1 || byClass[0].DocID != d1 {
		t.Fatalf("FailureClass filter: len=%d err=%v", len(byClass), err)
	}

	info, err := store.InspectDLQ(ctx, d1)
	if err != nil {
		t.Fatalf("InspectDLQ d1: %v", err)
	}
	if info.DocID != d1 || info.Status != "QUARANTINED" || info.AttemptEpoch != 1 || len(info.History) != 1 || info.Extraction != nil {
		t.Fatalf("unexpected inspection: %+v", info)
	}

	if _, err := store.InspectDLQ(ctx, uuid.New()); !errors.Is(err, dlq.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}
