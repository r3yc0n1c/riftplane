package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/r3yc0n1c/riftplane/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

const (
	defaultBatchSize        = 100
	defaultFallbackInterval = 250 * time.Millisecond
	defaultBackoffBase      = 50 * time.Millisecond
	defaultBackoffMax       = 5 * time.Second
)

// Producer publishes Kafka records synchronously.
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// Clock abstracts time for deterministic relay scheduling.
type Clock interface {
	Now() time.Time
	NewTicker(d time.Duration) *time.Ticker
	After(d time.Duration) <-chan time.Time
}

type realClock struct{}

func (realClock) Now() time.Time                        { return time.Now() }
func (realClock) NewTicker(d time.Duration) *time.Ticker { return time.NewTicker(d) }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// RelayOption configures a Relay.
type RelayOption func(*Relay)

// WithFallbackInterval sets the polling fallback interval when no NOTIFY arrives.
func WithFallbackInterval(d time.Duration) RelayOption {
	return func(r *Relay) {
		if d > 0 {
			r.fallbackInterval = d
		}
	}
}

// WithBatchSize sets the maximum rows claimed per transaction.
func WithBatchSize(n int) RelayOption {
	return func(r *Relay) {
		if n > 0 {
			r.batchSize = n
		}
	}
}

// WithBackoff sets the exponential backoff base and cap on publish errors.
func WithBackoff(base, max time.Duration) RelayOption {
	return func(r *Relay) {
		if base > 0 {
			r.backoffBase = base
		}
		if max > 0 {
			r.backoffMax = max
		}
	}
}

// WithClock injects a Clock implementation.
func WithClock(c Clock) RelayOption {
	return func(r *Relay) {
		if c != nil {
			r.clock = c
		}
	}
}

// WithLogger injects a structured logger.
func WithLogger(l *slog.Logger) RelayOption {
	return func(r *Relay) {
		if l != nil {
			r.log = l
		}
	}
}

// WithRelayMetrics injects Prometheus metrics collectors.
func WithRelayMetrics(m *RelayMetrics) RelayOption {
	return func(r *Relay) {
		r.metrics = m
	}
}

// NewKgoProducer creates an idempotent Redpanda producer with acks=all and zstd compression.
func NewKgoProducer(brokers []string) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return client, nil
}

// Relay claims unpublished outbox rows and publishes them to Redpanda.
type Relay struct {
	pool             *pgxpool.Pool
	producer         Producer
	batchSize        int
	fallbackInterval time.Duration
	backoffBase      time.Duration
	backoffMax       time.Duration
	clock            Clock
	log              *slog.Logger
	metrics          *RelayMetrics
	ready            atomic.Bool
}

// NewRelay constructs a Relay.
func NewRelay(pool *pgxpool.Pool, producer Producer, opts ...RelayOption) *Relay {
	r := &Relay{
		pool:             pool,
		producer:         producer,
		batchSize:        defaultBatchSize,
		fallbackInterval: defaultFallbackInterval,
		backoffBase:      defaultBackoffBase,
		backoffMax:       defaultBackoffMax,
		clock:            realClock{},
		log:              slog.Default(),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Ready reports whether LISTEN outbox_wakeup is active.
func (r *Relay) Ready() bool {
	return r.ready.Load()
}

// Run listens for outbox_wakeup notifications and drains batches until ctx is cancelled.
// An in-flight batch is allowed to finish cleanly before Run returns.
func (r *Relay) Run(ctx context.Context) error {
	listenConn, err := r.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire listen conn: %w", err)
	}
	defer listenConn.Release()

	if _, err := listenConn.Exec(ctx, "LISTEN outbox_wakeup"); err != nil {
		return fmt.Errorf("LISTEN outbox_wakeup: %w", err)
	}
	r.ready.Store(true)
	defer r.ready.Store(false)

	notifyCh := make(chan struct{}, 1)
	waitDone := make(chan struct{})
	go func() {
		defer close(waitDone)
		for {
			_, err := listenConn.Conn().WaitForNotification(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				r.log.Warn("listen notification error", "err", err)
				select {
				case <-ctx.Done():
					return
				case <-r.clock.After(r.backoffBase):
				}
				continue
			}
			select {
			case notifyCh <- struct{}{}:
			default:
			}
		}
	}()

	ticker := r.clock.NewTicker(r.fallbackInterval)
	defer ticker.Stop()

	backoff := time.Duration(0)
	// Drain any rows committed before LISTEN was established.
	r.drainLoop(ctx, &backoff)
	if r.metrics != nil {
		if err := r.SampleLag(ctx); err != nil {
			r.log.Warn("sample outbox lag failed", "err", err)
		}
	}

	for {
		select {
		case <-ctx.Done():
			<-waitDone
			return nil
		case <-notifyCh:
			r.drainLoop(ctx, &backoff)
		case <-ticker.C:
			r.drainLoop(ctx, &backoff)
			if r.metrics != nil {
				if err := r.SampleLag(ctx); err != nil {
					r.log.Warn("sample outbox lag failed", "err", err)
				}
			}
		}
	}
}

// SampleLag queries pending outbox count and oldest age and updates lag gauges.
func (r *Relay) SampleLag(ctx context.Context) error {
	if r.metrics == nil {
		return nil
	}
	var count int64
	var oldestAge float64
	if err := r.pool.QueryRow(ctx, `
		SELECT COUNT(*), COALESCE(EXTRACT(EPOCH FROM (now() - MIN(created_at))), 0)
		FROM outbox_events
		WHERE published_at IS NULL
	`).Scan(&count, &oldestAge); err != nil {
		return fmt.Errorf("sample outbox lag: %w", err)
	}
	r.metrics.UnpublishedCount.Set(float64(count))
	r.metrics.OldestUnpublishedAge.Set(oldestAge)
	return nil
}

func (r *Relay) drainLoop(ctx context.Context, backoff *time.Duration) {
	for {
		if ctx.Err() != nil {
			return
		}
		claimed, err := r.drainBatch(ctx)
		if err != nil {
			r.log.Error("outbox batch publish failed", "err", err)
			if *backoff == 0 {
				*backoff = r.backoffBase
			} else {
				*backoff *= 2
				if *backoff > r.backoffMax {
					*backoff = r.backoffMax
				}
			}
			select {
			case <-ctx.Done():
			case <-r.clock.After(*backoff):
			}
			return
		}
		*backoff = 0
		if claimed < r.batchSize {
			return
		}
	}
}

type outboxRow struct {
	id           int64
	docID        uuid.UUID
	topic        string
	partitionKey string
	payload      []byte
	traceContext string
	attemptEpoch int
}

func (r *Relay) drainBatch(parentCtx context.Context) (int, error) {
	// Detach cancellation so an in-flight batch commits cleanly on graceful shutdown.
	ctx := context.WithoutCancel(parentCtx)
	start := r.clock.Now()

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT id, doc_id, topic, partition_key, payload, trace_context, attempt_epoch
		FROM outbox_events
		WHERE published_at IS NULL
		ORDER BY id ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, r.batchSize)
	if err != nil {
		return 0, fmt.Errorf("claim outbox batch: %w", err)
	}

	var batch []outboxRow
	for rows.Next() {
		var row outboxRow
		if err := rows.Scan(
			&row.id,
			&row.docID,
			&row.topic,
			&row.partitionKey,
			&row.payload,
			&row.traceContext,
			&row.attemptEpoch,
		); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan outbox row: %w", err)
		}
		batch = append(batch, row)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("iterate outbox rows: %w", err)
	}
	if len(batch) == 0 {
		return 0, nil
	}

	records := make([]*kgo.Record, len(batch))
	ids := make([]int64, len(batch))
	spans := make([]trace.Span, len(batch))
	tracer := otel.Tracer("relay")
	for i, row := range batch {
		ids[i] = row.id
		parentCtx := telemetry.ExtractTraceparent(ctx, row.traceContext)
		spanCtx, span := tracer.Start(parentCtx, "relay.publish_redpanda", trace.WithSpanKind(trace.SpanKindProducer))
		spans[i] = span
		tp := telemetry.InjectTraceparent(spanCtx)
		if tp == "" {
			tp = row.traceContext
		}
		records[i] = &kgo.Record{
			Topic: row.topic,
			Key:   []byte(row.partitionKey),
			Value: row.payload,
			Headers: []kgo.RecordHeader{
				{Key: "traceparent", Value: []byte(tp)},
				{Key: "x-attempt-epoch", Value: []byte(strconv.Itoa(row.attemptEpoch))},
			},
		}
	}

	produceErr := r.producer.ProduceSync(ctx, records...).FirstErr()
	for _, span := range spans {
		if produceErr != nil {
			span.RecordError(produceErr)
		}
		span.End()
	}
	if produceErr != nil {
		if r.metrics != nil {
			for _, row := range batch {
				r.metrics.PublishErrorsTotal.WithLabelValues(row.topic).Inc()
			}
		}
		return 0, fmt.Errorf("produce sync: %w", produceErr)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE outbox_events
		SET published_at = now()
		WHERE id = ANY($1)
	`, ids); err != nil {
		return 0, fmt.Errorf("mark published: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit tx: %w", err)
	}
	if r.metrics != nil {
		r.metrics.BatchDuration.Observe(r.clock.Now().Sub(start).Seconds())
		for _, row := range batch {
			r.metrics.PublishedTotal.WithLabelValues(row.topic).Inc()
		}
	}
	return len(batch), nil
}
