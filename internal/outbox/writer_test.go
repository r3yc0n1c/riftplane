package outbox_test

import (
	"context"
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
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/storage"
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

func contextWithTrace(t *testing.T) (context.Context, string) {
	t.Helper()
	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("TraceIDFromHex: %v", err)
	}
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("SpanIDFromHex: %v", err)
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	return trace.ContextWithSpanContext(context.Background(), sc), "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
}

func TestFreshFastLaneIngest(t *testing.T) {
	pool := setupPostgres(t)
	store := outbox.NewStore(pool)
	ctx, wantTrace := contextWithTrace(t)

	docID := uuid.New()
	sha := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	res, err := store.CommitIngestedDocument(ctx, outbox.IngestRequest{
		DocID:          docID,
		TenantID:       "tenant-a",
		IdempotencyKey: "idem-1",
		DocType:        riftplanev1.DocType_DOC_TYPE_GST_INVOICE,
		SHA256:         sha,
		S3URI:          "s3://riftplane-raw/tenant-a/2026-12/" + docID.String() + ".pdf",
		Lane:           storage.LaneFast,
	})
	if err != nil {
		t.Fatalf("CommitIngestedDocument: %v", err)
	}
	if res.DocID != docID || res.Status != "INGESTED" || res.Deduplicated || res.AssignedLane != "fast" {
		t.Fatalf("unexpected result: %+v", res)
	}

	var docCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM documents WHERE doc_id = $1`, docID).Scan(&docCount); err != nil {
		t.Fatalf("count documents: %v", err)
	}
	if docCount != 1 {
		t.Fatalf("expected 1 document row, got %d", docCount)
	}

	var topic, partitionKey, traceCtx string
	var payload []byte
	err = pool.QueryRow(ctx, `
		SELECT topic, partition_key, trace_context, payload
		FROM outbox_events WHERE doc_id = $1
	`, docID).Scan(&topic, &partitionKey, &traceCtx, &payload)
	if err != nil {
		t.Fatalf("select outbox_events: %v", err)
	}
	if topic != "docs.ingested.fast" || partitionKey != "tenant-a" || traceCtx != wantTrace {
		t.Fatalf("unexpected outbox row: topic=%q partitionKey=%q traceCtx=%q", topic, partitionKey, traceCtx)
	}

	var ev riftplanev1.DocumentIngestedEvent
	if err := proto.Unmarshal(payload, &ev); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if ev.GetDocId() != docID.String() || ev.GetTenantId() != "tenant-a" || ev.GetTraceparent() != wantTrace || ev.GetAssignedLane() != "fast" {
		t.Fatalf("unexpected event payload: %+v", &ev)
	}
}

func TestTier1Concurrency(t *testing.T) {
	pool := setupPostgres(t)
	store := outbox.NewStore(pool)
	ctx := context.Background()

	const n = 10
	sha := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	results := make([]outbox.IngestResult, n)
	errs := make([]error, n)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			docID := uuid.New()
			results[idx], errs[idx] = store.CommitIngestedDocument(ctx, outbox.IngestRequest{
				DocID:          docID,
				TenantID:       "tenant-a",
				IdempotencyKey: "idem-concurrent",
				DocType:        riftplanev1.DocType_DOC_TYPE_GST_INVOICE,
				SHA256:         sha,
				S3URI:          "s3://riftplane-raw/tenant-a/2026-12/" + docID.String() + ".pdf",
				Lane:           storage.LaneFast,
			})
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d error: %v", i, err)
		}
	}
	firstID := results[0].DocID
	for i, res := range results {
		if res.DocID != firstID {
			t.Fatalf("goroutine %d got doc_id %s, want %s", i, res.DocID, firstID)
		}
	}

	var outboxCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events`).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox_events: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("expected 1 outbox_events row, got %d", outboxCount)
	}

	rec, found, err := store.CheckIdempotency(ctx, "tenant-a", "idem-concurrent")
	if err != nil || !found || rec.DocID != firstID {
		t.Fatalf("CheckIdempotency got rec=%+v found=%v err=%v", rec, found, err)
	}
}

func TestTier2SameTenantContentDedup(t *testing.T) {
	pool := setupPostgres(t)
	store := outbox.NewStore(pool)
	ctx := context.Background()

	sha := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	canonicalID := uuid.New()
	_, err := pool.Exec(ctx, `
		INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status)
		VALUES ($1, 'tenant-a', 'idem-orig', 'GST_INVOICE', $2, 's3://riftplane-raw/a.pdf', 'VALIDATED')
	`, canonicalID, sha)
	if err != nil {
		t.Fatalf("seed canonical doc: %v", err)
	}

	dupID := uuid.New()
	res, err := store.CommitIngestedDocument(ctx, outbox.IngestRequest{
		DocID:          dupID,
		TenantID:       "tenant-a",
		IdempotencyKey: "idem-dup",
		DocType:        riftplanev1.DocType_DOC_TYPE_GST_INVOICE,
		SHA256:         sha,
		S3URI:          "s3://riftplane-raw/b.pdf",
		Lane:           storage.LaneFast,
	})
	if err != nil {
		t.Fatalf("CommitIngestedDocument: %v", err)
	}
	if !res.Deduplicated || res.Status != "VALIDATED" || res.CanonicalDocID == nil || *res.CanonicalDocID != canonicalID {
		t.Fatalf("unexpected dedup result: %+v", res)
	}

	var outboxCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE doc_id = $1`, dupID).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox_events: %v", err)
	}
	if outboxCount != 0 {
		t.Fatalf("expected 0 outbox_events rows, got %d", outboxCount)
	}
}

func TestCrossTenantIsolation(t *testing.T) {
	pool := setupPostgres(t)
	store := outbox.NewStore(pool)
	ctx := context.Background()

	sha := "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	tenantADoc := uuid.New()
	_, err := pool.Exec(ctx, `
		INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status)
		VALUES ($1, 'tenant-a', 'idem-a', 'GST_INVOICE', $2, 's3://riftplane-raw/a.pdf', 'VALIDATED')
	`, tenantADoc, sha)
	if err != nil {
		t.Fatalf("seed tenant-a doc: %v", err)
	}

	tenantBDoc := uuid.New()
	res, err := store.CommitIngestedDocument(ctx, outbox.IngestRequest{
		DocID:          tenantBDoc,
		TenantID:       "tenant-b",
		IdempotencyKey: "idem-b",
		DocType:        riftplanev1.DocType_DOC_TYPE_GST_INVOICE,
		SHA256:         sha,
		S3URI:          "s3://riftplane-raw/b.pdf",
		Lane:           storage.LaneOCR,
	})
	if err != nil {
		t.Fatalf("CommitIngestedDocument: %v", err)
	}
	if res.Deduplicated || res.Status != "INGESTED" || res.CanonicalDocID != nil || res.AssignedLane != "ocr" {
		t.Fatalf("expected fresh ingest for tenant-b, got %+v", res)
	}

	var outboxCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE doc_id = $1 AND topic = 'docs.ingested.ocr'`, tenantBDoc).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox_events: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("expected 1 outbox_events row for tenant-b, got %d", outboxCount)
	}
}

func TestPoisonEncryptedQuarantine(t *testing.T) {
	pool := setupPostgres(t)
	store := outbox.NewStore(pool)
	ctx, wantTrace := contextWithTrace(t)

	docID := uuid.New()
	sha := "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	res, err := store.CommitIngestedDocument(ctx, outbox.IngestRequest{
		DocID:          docID,
		TenantID:       "tenant-a",
		IdempotencyKey: "idem-poison",
		DocType:        riftplanev1.DocType_DOC_TYPE_DISCOM_BILL,
		SHA256:         sha,
		S3URI:          "s3://riftplane-raw/tenant-a/2026-12/" + docID.String() + ".pdf",
		Lane:           storage.LanePoisonEncrypted,
	})
	if err != nil {
		t.Fatalf("CommitIngestedDocument: %v", err)
	}
	if res.Status != "QUARANTINED" || res.AssignedLane != "skipped" {
		t.Fatalf("unexpected poison result: %+v", res)
	}

	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM documents WHERE doc_id = $1`, docID).Scan(&status); err != nil || status != "QUARANTINED" {
		t.Fatalf("expected QUARANTINED document, got status=%q err=%v", status, err)
	}

	var failureClass string
	if err := pool.QueryRow(ctx, `SELECT failure_class FROM dlq_records WHERE doc_id = $1`, docID).Scan(&failureClass); err != nil || failureClass != "POISON_PILL" {
		t.Fatalf("expected POISON_PILL dlq_record, got %q err=%v", failureClass, err)
	}

	var topic string
	var payload []byte
	if err := pool.QueryRow(ctx, `SELECT topic, payload FROM outbox_events WHERE doc_id = $1`, docID).Scan(&topic, &payload); err != nil {
		t.Fatalf("select outbox_events: %v", err)
	}
	if topic != "docs.dlq" {
		t.Fatalf("expected topic docs.dlq, got %q", topic)
	}
	var ev riftplanev1.DocumentDLQEvent
	if err := proto.Unmarshal(payload, &ev); err != nil {
		t.Fatalf("unmarshal DocumentDLQEvent: %v", err)
	}
	if ev.GetDocId() != docID.String() || ev.GetErrorCode() != "POISON_PILL" || ev.GetTraceparent() != wantTrace {
		t.Fatalf("unexpected DLQ event: %+v", &ev)
	}
}

func TestAtomicityRollbackOnOutboxFailure(t *testing.T) {
	pool := setupPostgres(t)
	store := outbox.NewStore(pool)
	ctx := context.Background()

	// Induce an outbox_events insert failure with a rejecting CHECK constraint.
	if _, err := pool.Exec(ctx, `ALTER TABLE outbox_events ADD CONSTRAINT fail_insert CHECK (false)`); err != nil {
		t.Fatalf("add failing constraint: %v", err)
	}

	docID := uuid.New()
	_, err := store.CommitIngestedDocument(ctx, outbox.IngestRequest{
		DocID:          docID,
		TenantID:       "tenant-a",
		IdempotencyKey: "idem-rollback",
		DocType:        riftplanev1.DocType_DOC_TYPE_GST_INVOICE,
		SHA256:         "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		S3URI:          "s3://riftplane-raw/tenant-a/2026-12/" + docID.String() + ".pdf",
		Lane:           storage.LaneFast,
	})
	if err == nil {
		t.Fatalf("expected error from failing outbox_events insert")
	}

	var docCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM documents WHERE doc_id = $1`, docID).Scan(&docCount); err != nil {
		t.Fatalf("count documents: %v", err)
	}
	if docCount != 0 {
		t.Fatalf("expected 0 documents after rollback, got %d", docCount)
	}
}
