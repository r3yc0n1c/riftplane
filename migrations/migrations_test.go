package migrations_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func setupPostgres(t *testing.T) (*pgxpool.Pool, string) {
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
	if err := goose.Up(db, "."); err != nil {
		t.Fatalf("goose.Up: %v", err)
	}

	return pool, connStr
}

func TestUniqueTenantIdempotencyKey(t *testing.T) {
	pool, _ := setupPostgres(t)
	ctx := context.Background()

	_, err := pool.Exec(ctx, `
		INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status)
		VALUES ($1, 'tenant-a', 'idem-1', 'GST_INVOICE', repeat('a', 64), 's3://riftplane-raw/a.pdf', 'INGESTED')
	`, uuid.New())
	if err != nil {
		t.Fatalf("first insert: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status)
		VALUES ($1, 'tenant-a', 'idem-1', 'GST_INVOICE', repeat('b', 64), 's3://riftplane-raw/b.pdf', 'INGESTED')
	`, uuid.New())
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("expected unique_violation (23505), got: %v", err)
	}
}

func TestCheckConstraints(t *testing.T) {
	pool, _ := setupPostgres(t)
	ctx := context.Background()

	cases := []struct {
		name    string
		docType string
		status  string
	}{
		{"invalid_doc_type", "UNKNOWN_TYPE", "INGESTED"},
		{"invalid_status", "GST_INVOICE", "PENDING"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := pool.Exec(ctx, `
				INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status)
				VALUES ($1, 'tenant-a', $2, $3, repeat('c', 64), 's3://riftplane-raw/c.pdf', $4)
			`, uuid.New(), tc.name, tc.docType, tc.status)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
				t.Fatalf("expected check_violation (23514), got: %v", err)
			}
		})
	}
}

func TestOutboxNotifyTrigger(t *testing.T) {
	pool, _ := setupPostgres(t)
	ctx := context.Background()

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire conn: %v", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, "LISTEN outbox_wakeup"); err != nil {
		t.Fatalf("LISTEN: %v", err)
	}

	docID := uuid.New()
	_, err = pool.Exec(ctx, `
		INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status)
		VALUES ($1, 'tenant-a', 'idem-notify', 'DISCOM_BILL', repeat('d', 64), 's3://riftplane-raw/d.pdf', 'INGESTED')
	`, docID)
	if err != nil {
		t.Fatalf("insert document: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO outbox_events (doc_id, topic, partition_key, payload, trace_context)
		VALUES ($1, 'docs.ingested.fast', 'tenant-a', $2, '00-abc-def-01')
	`, docID, []byte("payload"))
	if err != nil {
		t.Fatalf("insert outbox_events: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	notif, err := conn.Conn().WaitForNotification(waitCtx)
	if err != nil {
		t.Fatalf("WaitForNotification within 100ms: %v", err)
	}
	if notif.Channel != "outbox_wakeup" {
		t.Fatalf("expected channel outbox_wakeup, got %q", notif.Channel)
	}
}

func TestGooseDownUpIdempotent(t *testing.T) {
	pool, _ := setupPostgres(t)
	ctx := context.Background()
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()

	if err := goose.DownTo(db, ".", 0); err != nil {
		t.Fatalf("goose.DownTo: %v", err)
	}

	var tableCount, triggerCount, funcCount int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'public' AND table_name IN ('documents', 'outbox_events', 'extraction_results', 'dlq_records')
	`).Scan(&tableCount); err != nil {
		t.Fatalf("count tables: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_trigger WHERE tgname = 'trg_outbox_notify'
	`).Scan(&triggerCount); err != nil {
		t.Fatalf("count triggers: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_proc WHERE proname = 'notify_outbox_event'
	`).Scan(&funcCount); err != nil {
		t.Fatalf("count functions: %v", err)
	}

	if tableCount != 0 || triggerCount != 0 || funcCount != 0 {
		t.Fatalf("expected 0 leftovers after Down, got tables=%d triggers=%d funcs=%d", tableCount, triggerCount, funcCount)
	}

	if err := goose.Up(db, "."); err != nil {
		t.Fatalf("goose.Up after Down: %v", err)
	}

	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'public' AND table_name IN ('documents', 'outbox_events', 'extraction_results', 'dlq_records')
	`).Scan(&tableCount); err != nil {
		t.Fatalf("recount tables: %v", err)
	}
	if tableCount != 4 {
		t.Fatalf("expected 4 tables after Up, got %d", tableCount)
	}
}
