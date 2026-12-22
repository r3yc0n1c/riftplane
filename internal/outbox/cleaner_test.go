package outbox_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/r3yc0n1c/riftplane/internal/outbox"
)

func gaugeValue(t *testing.T, m *outbox.RelayMetrics, name string) float64 {
	t.Helper()
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, f := range families {
		if f.GetName() == name && len(f.GetMetric()) > 0 {
			return f.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("metric %s not found", name)
	return 0
}

func TestCleaner_DeletesOnlyExpiredPublishedInBoundedBatches(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()

	insert := func(tenantID uuid.UUID, createdAt time.Time, publishedAt *time.Time) {
		t.Helper()
		docID := uuid.New()
		_, err := pool.Exec(ctx, `
			INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status)
			VALUES ($1, $2, $3, 'AUTO', $4, $5, 'INGESTED')
		`, docID, tenantID.String(), uuid.NewString(), uuid.NewString()+uuid.NewString()[:28], "s3://riftplane-raw/"+docID.String())
		if err != nil {
			t.Fatalf("insert document: %v", err)
		}
		_, err = pool.Exec(ctx, `
			INSERT INTO outbox_events (doc_id, topic, partition_key, payload, trace_context, created_at, published_at)
			VALUES ($1, $2, $3, $4, '00-00000000000000000000000000000000-0000000000000000-01', $5, $6)
		`, docID, outbox.TopicIngestedFast, tenantID.String(), []byte("payload"), createdAt, publishedAt)
		if err != nil {
			t.Fatalf("insert outbox_events: %v", err)
		}
	}

	tenantID := uuid.New()
	now := time.Now().UTC()
	oldTime := now.Add(-25 * time.Hour)
	recentTime := now.Add(-1 * time.Hour)

	// 5 expired published rows, 2 recent published rows, 2 old unpublished rows.
	for i := 0; i < 5; i++ {
		insert(tenantID, oldTime, &oldTime)
	}
	for i := 0; i < 2; i++ {
		insert(tenantID, recentTime, &recentTime)
	}
	for i := 0; i < 2; i++ {
		insert(tenantID, oldTime, nil)
	}

	cleaner := outbox.NewCleaner(pool,
		outbox.WithRetention(24*time.Hour),
		outbox.WithCleanerBatchSize(2),
	)

	deleted, err := cleaner.CleanOnce(ctx)
	if err != nil {
		t.Fatalf("CleanOnce #1: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("expected 2 deleted in first bounded batch, got %d", deleted)
	}

	// Drain remaining expired rows.
	deleted, err = cleaner.CleanOnce(ctx)
	if err != nil {
		t.Fatalf("CleanOnce #2: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("expected 2 deleted in second bounded batch, got %d", deleted)
	}

	deleted, err = cleaner.CleanOnce(ctx)
	if err != nil {
		t.Fatalf("CleanOnce #3: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("expected 1 deleted in final batch, got %d", deleted)
	}

	deleted, err = cleaner.CleanOnce(ctx)
	if err != nil {
		t.Fatalf("CleanOnce #4: %v", err)
	}
	if deleted != 0 {
		t.Fatalf("expected 0 deleted after drain, got %d", deleted)
	}

	var remainingPublished, remainingUnpublished int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE published_at IS NOT NULL`).Scan(&remainingPublished); err != nil {
		t.Fatalf("count published: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL`).Scan(&remainingUnpublished); err != nil {
		t.Fatalf("count unpublished: %v", err)
	}
	if remainingPublished != 2 {
		t.Fatalf("expected 2 recent published rows untouched, got %d", remainingPublished)
	}
	if remainingUnpublished != 2 {
		t.Fatalf("expected 2 unpublished rows untouched, got %d", remainingUnpublished)
	}
}

func TestRelay_LagGauges(t *testing.T) {
	pool := setupPostgres(t)
	ctx := context.Background()

	metrics := outbox.NewRelayMetrics(nil)
	relay := outbox.NewRelay(pool, nil, outbox.WithRelayMetrics(metrics))

	if err := relay.SampleLag(ctx); err != nil {
		t.Fatalf("SampleLag empty: %v", err)
	}
	if got := gaugeValue(t, metrics, "riftplane_outbox_unpublished_count"); got != 0 {
		t.Fatalf("expected unpublished_count=0 when empty, got %v", got)
	}
	if got := gaugeValue(t, metrics, "riftplane_outbox_oldest_unpublished_age_seconds"); got != 0 {
		t.Fatalf("expected oldest_unpublished_age_seconds=0 when empty, got %v", got)
	}

	tenantID := uuid.New()
	oldTime := time.Now().UTC().Add(-10 * time.Second)
	for i := 0; i < 3; i++ {
		docID := uuid.New()
		if _, err := pool.Exec(ctx, `
			INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status)
			VALUES ($1, $2, $3, 'AUTO', $4, $5, 'INGESTED')
		`, docID, tenantID.String(), uuid.NewString(), uuid.NewString()+uuid.NewString()[:28], "s3://riftplane-raw/"+docID.String()); err != nil {
			t.Fatalf("insert document: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO outbox_events (doc_id, topic, partition_key, payload, trace_context, created_at)
			VALUES ($1, $2, $3, $4, '00-00000000000000000000000000000000-0000000000000000-01', $5)
		`, docID, outbox.TopicIngestedFast, tenantID.String(), []byte("payload"), oldTime); err != nil {
			t.Fatalf("insert outbox_events: %v", err)
		}
	}

	if err := relay.SampleLag(ctx); err != nil {
		t.Fatalf("SampleLag populated: %v", err)
	}
	if got := gaugeValue(t, metrics, "riftplane_outbox_unpublished_count"); got != 3 {
		t.Fatalf("expected unpublished_count=3, got %v", got)
	}
	if got := gaugeValue(t, metrics, "riftplane_outbox_oldest_unpublished_age_seconds"); got < 5 {
		t.Fatalf("expected oldest_unpublished_age_seconds>=5, got %v", got)
	}

	if _, err := pool.Exec(ctx, `UPDATE outbox_events SET published_at = now()`); err != nil {
		t.Fatalf("mark published: %v", err)
	}
	if err := relay.SampleLag(ctx); err != nil {
		t.Fatalf("SampleLag drained: %v", err)
	}
	if got := gaugeValue(t, metrics, "riftplane_outbox_unpublished_count"); got != 0 {
		t.Fatalf("expected unpublished_count=0 after drain, got %v", got)
	}
	if got := gaugeValue(t, metrics, "riftplane_outbox_oldest_unpublished_age_seconds"); got != 0 {
		t.Fatalf("expected oldest_unpublished_age_seconds=0 after drain, got %v", got)
	}
}
