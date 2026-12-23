package outbox_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/storage"
)

func setupPostgresAndRedpanda(t *testing.T) (*pgxpool.Pool, string) {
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
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = pgContainer.Terminate(context.Background()) })

	rpContainer, err := redpanda.Run(ctx,
		"docker.redpanda.com/redpandadata/redpanda:v24.2.7",
		redpanda.WithAutoCreateTopics(),
	)
	if err != nil {
		t.Fatalf("start redpanda: %v", err)
	}
	t.Cleanup(func() { _ = rpContainer.Terminate(context.Background()) })

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("pg conn string: %v", err)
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

	broker, err := rpContainer.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatalf("redpanda seed broker: %v", err)
	}
	// Redpanda module wait strategy only waits for port mapping, not broker readiness.
	pingClient, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatalf("ping client: %v", err)
	}
	defer pingClient.Close()
	deadline := time.Now().Add(30 * time.Second)
	for {
		pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
		err = pingClient.Ping(pctx)
		pcancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("redpanda not ready: %v", err)
		}
		time.Sleep(250 * time.Millisecond)
	}
	// Pre-create topic so first publish latency isn't skewed by auto-creation.
	if _, _, err := rpContainer.Exec(ctx, []string{"rpk", "topic", "create", outbox.TopicIngestedFast}); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	return pool, broker
}

func headerValue(rec *kgo.Record, key string) (string, bool) {
	for _, h := range rec.Headers {
		if h.Key == key {
			return string(h.Value), true
		}
	}
	return "", false
}

func TestRelay_ListenWakeup(t *testing.T) {
	pool, broker := setupPostgresAndRedpanda(t)

	producer, err := outbox.NewKgoProducer([]string{broker})
	if err != nil {
		t.Fatalf("NewKgoProducer: %v", err)
	}
	defer producer.Close()

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			outbox.TopicIngestedFast: {0: kgo.NewOffset().AtStart()},
		}),
	)
	if err != nil {
		t.Fatalf("consumer NewClient: %v", err)
	}
	defer consumer.Close()

	if err := producer.Ping(context.Background()); err != nil {
		t.Fatalf("producer.Ping: %v", err)
	}
	// Warm InitProducerID so the 500ms LISTEN assertion doesn't include cold handshake.
	_ = producer.ProduceSync(context.Background(), &kgo.Record{
		Topic: "docs.warmup",
		Value: []byte("warm"),
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	consumer.PollFetches(warmCtx)
	warmCancel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	relay := outbox.NewRelay(pool, producer, outbox.WithFallbackInterval(10*time.Second))
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("relay.Run: %v", err)
		}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for !relay.Ready() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !relay.Ready() {
		t.Fatal("relay did not become ready")
	}

	store := outbox.NewStore(pool)
	traceCtx, traceparent := contextWithTrace(t)
	start := time.Now()
	res, err := store.CommitIngestedDocument(traceCtx, outbox.IngestRequest{
		DocID:          uuid.New(),
		TenantID:       "tenant-wakeup",
		IdempotencyKey: "key-1",
		DocType:        riftplanev1.DocType_DOC_TYPE_GST_INVOICE,
		SHA256:         "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		S3URI:          "s3://riftplane-raw/tenant-wakeup/1.pdf",
		Lane:           storage.LaneFast,
	})
	if err != nil {
		t.Fatalf("CommitIngestedDocument: %v", err)
	}

	var wantPayload []byte
	var publishedAt *time.Time
	pubDeadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(pubDeadline) {
		if err := pool.QueryRow(ctx, `SELECT payload, published_at FROM outbox_events WHERE doc_id = $1`, res.DocID).Scan(&wantPayload, &publishedAt); err != nil {
			t.Fatalf("select outbox row: %v", err)
		}
		if publishedAt != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if publishedAt == nil {
		t.Fatalf("relay did not publish via LISTEN outbox_wakeup within 1s (elapsed %v)", time.Since(start))
	}
	publishElapsed := time.Since(start)
	t.Logf("LISTEN wakeup publish latency: %v", publishElapsed)
	if publishElapsed >= 1*time.Second {
		t.Fatalf("relay publish latency %v, want < 1s", publishElapsed)
	}

	pollCtx, pollCancel := context.WithTimeout(ctx, 3*time.Second)
	defer pollCancel()
	fetches := consumer.PollFetches(pollCtx)
	if errs := fetches.Errors(); len(errs) > 0 {
		t.Fatalf("PollFetches errors: %v", errs)
	}
	records := fetches.Records()
	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}
	e2eElapsed := time.Since(start)
	t.Logf("LISTEN wakeup end-to-end receipt: %v", e2eElapsed)
	if e2eElapsed >= 3*time.Second {
		t.Fatalf("end-to-end receipt %v, want < 3s", e2eElapsed)
	}

	rec := records[0]
	if string(rec.Key) != "tenant-wakeup" {
		t.Fatalf("key = %q, want tenant-wakeup", rec.Key)
	}
	if got, ok := headerValue(rec, "traceparent"); !ok || got != traceparent {
		t.Fatalf("traceparent = %q (ok=%v), want %q", got, ok, traceparent)
	}
	if got, ok := headerValue(rec, "x-attempt-epoch"); !ok || got != "1" {
		t.Fatalf("x-attempt-epoch = %q (ok=%v), want \"1\"", got, ok)
	}
	if string(rec.Value) != string(wantPayload) {
		t.Fatalf("payload bytes mismatch")
	}

	var ev riftplanev1.DocumentIngestedEvent
	if err := proto.Unmarshal(rec.Value, &ev); err != nil {
		t.Fatalf("proto.Unmarshal: %v", err)
	}
	if ev.DocId != res.DocID.String() {
		t.Fatalf("ev.DocId = %s, want %s", ev.DocId, res.DocID)
	}
}

func TestRelay_ConcurrentSkipLocked(t *testing.T) {
	pool, broker := setupPostgresAndRedpanda(t)

	producer, err := outbox.NewKgoProducer([]string{broker})
	if err != nil {
		t.Fatalf("NewKgoProducer: %v", err)
	}
	defer producer.Close()

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			outbox.TopicIngestedFast: {0: kgo.NewOffset().AtStart()},
		}),
	)
	if err != nil {
		t.Fatalf("consumer NewClient: %v", err)
	}
	defer consumer.Close()

	const total = 250
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i := 0; i < total; i++ {
		docID := uuid.New()
		tenant := fmt.Sprintf("tenant-%d", i%10)
		sha := fmt.Sprintf("%064x", i)
		_, err := pool.Exec(ctx, `
			INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, status)
			VALUES ($1, $2, $3, 'GST_INVOICE', $4, 's3://b/k.pdf', 'INGESTED')
		`, docID, tenant, fmt.Sprintf("idem-%d", i), sha)
		if err != nil {
			t.Fatalf("insert doc %d: %v", i, err)
		}
		payload, _ := proto.Marshal(&riftplanev1.DocumentIngestedEvent{
			DocId:        docID.String(),
			TenantId:     tenant,
			AttemptEpoch: 1,
		})
		_, err = pool.Exec(ctx, `
			INSERT INTO outbox_events (doc_id, topic, partition_key, payload, trace_context, attempt_epoch)
			VALUES ($1, $2, $3, $4, '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01', 1)
		`, docID, outbox.TopicIngestedFast, tenant, payload)
		if err != nil {
			t.Fatalf("insert outbox %d: %v", i, err)
		}
	}

	r1 := outbox.NewRelay(pool, producer)
	r2 := outbox.NewRelay(pool, producer)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = r1.Run(ctx) }()
	go func() { defer wg.Done(); _ = r2.Run(ctx) }()

	seen := make(map[string]int, total)
	deadline := time.Now().Add(15 * time.Second)
	for len(seen) < total && time.Now().Before(deadline) {
		pctx, pcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		fetches := consumer.PollFetches(pctx)
		pcancel()
		for _, rec := range fetches.Records() {
			var ev riftplanev1.DocumentIngestedEvent
			if err := proto.Unmarshal(rec.Value, &ev); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			seen[ev.DocId]++
		}
	}

	cancel()
	wg.Wait()

	if len(seen) != total {
		t.Fatalf("received %d unique docs, want %d", len(seen), total)
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("doc %s published %d times, want 1", id, count)
		}
	}
}

type flakyProducer struct {
	fail atomic.Bool
	real outbox.Producer
}

func (f *flakyProducer) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	if f.fail.Load() {
		res := make(kgo.ProduceResults, len(rs))
		for i, r := range rs {
			res[i] = kgo.ProduceResult{Record: r, Err: fmt.Errorf("simulated redpanda outage")}
		}
		return res
	}
	return f.real.ProduceSync(ctx, rs...)
}

func TestRelay_BrokerFailureRollbackAndRecovery(t *testing.T) {
	pool, broker := setupPostgresAndRedpanda(t)

	realProd, err := outbox.NewKgoProducer([]string{broker})
	if err != nil {
		t.Fatalf("NewKgoProducer: %v", err)
	}
	defer realProd.Close()

	fp := &flakyProducer{real: realProd}
	fp.fail.Store(true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := outbox.NewStore(pool)
	res, err := store.CommitIngestedDocument(ctx, outbox.IngestRequest{
		DocID:          uuid.New(),
		TenantID:       "tenant-fail",
		IdempotencyKey: "key-fail-1",
		DocType:        riftplanev1.DocType_DOC_TYPE_GST_INVOICE,
		SHA256:         "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		S3URI:          "s3://riftplane-raw/tenant-fail/1.pdf",
		Lane:           storage.LaneFast,
	})
	if err != nil {
		t.Fatalf("CommitIngestedDocument: %v", err)
	}

	relay := outbox.NewRelay(pool, fp,
		outbox.WithFallbackInterval(50*time.Millisecond),
		outbox.WithBackoff(20*time.Millisecond, 100*time.Millisecond),
	)
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()

	// Give relay a few attempts while failing.
	time.Sleep(150 * time.Millisecond)

	var publishedAt *time.Time
	if err := pool.QueryRow(ctx, `SELECT published_at FROM outbox_events WHERE doc_id = $1`, res.DocID).Scan(&publishedAt); err != nil {
		t.Fatalf("query published_at: %v", err)
	}
	if publishedAt != nil {
		t.Fatalf("expected published_at IS NULL during outage, got %v", *publishedAt)
	}

	// Recover broker.
	fp.fail.Store(false)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := pool.QueryRow(ctx, `SELECT published_at FROM outbox_events WHERE doc_id = $1`, res.DocID).Scan(&publishedAt); err == nil && publishedAt != nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if publishedAt == nil {
		t.Fatal("row was not published after broker recovery")
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("relay.Run returned error: %v", err)
	}
}

type blockingProducer struct {
	started chan struct{}
	release chan struct{}
	real    outbox.Producer
}

func (b *blockingProducer) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	select {
	case <-b.started:
	default:
		close(b.started)
	}
	<-b.release
	return b.real.ProduceSync(ctx, rs...)
}

func TestRelay_GracefulShutdownFinishesInFlight(t *testing.T) {
	pool, broker := setupPostgresAndRedpanda(t)

	realProd, err := outbox.NewKgoProducer([]string{broker})
	if err != nil {
		t.Fatalf("NewKgoProducer: %v", err)
	}
	defer realProd.Close()

	bp := &blockingProducer{
		started: make(chan struct{}),
		release: make(chan struct{}),
		real:    realProd,
	}

	ctx, cancel := context.WithCancel(context.Background())

	store := outbox.NewStore(pool)
	res, err := store.CommitIngestedDocument(context.Background(), outbox.IngestRequest{
		DocID:          uuid.New(),
		TenantID:       "tenant-shutdown",
		IdempotencyKey: "key-sd-1",
		DocType:        riftplanev1.DocType_DOC_TYPE_GST_INVOICE,
		SHA256:         "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		S3URI:          "s3://riftplane-raw/tenant-shutdown/1.pdf",
		Lane:           storage.LaneFast,
	})
	if err != nil {
		t.Fatalf("CommitIngestedDocument: %v", err)
	}

	relay := outbox.NewRelay(pool, bp, outbox.WithFallbackInterval(50*time.Millisecond))
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()

	// Wait until batch publish is in-flight.
	select {
	case <-bp.started:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight publish never started")
	}

	// Trigger graceful shutdown while publish is blocked.
	cancel()
	select {
	case err := <-done:
		t.Fatalf("relay exited before in-flight batch finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	// Unblock in-flight publish.
	close(bp.release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("relay.Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("relay hung after in-flight batch completed")
	}

	var publishedAt *time.Time
	if err := pool.QueryRow(context.Background(), `SELECT published_at FROM outbox_events WHERE doc_id = $1`, res.DocID).Scan(&publishedAt); err != nil {
		t.Fatalf("query published_at: %v", err)
	}
	if publishedAt == nil {
		t.Fatal("in-flight batch was not marked published before shutdown")
	}
}
