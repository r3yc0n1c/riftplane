package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultCleanerRetention = 24 * time.Hour
	defaultCleanerBatchSize = 1000
	defaultCleanerInterval  = 5 * time.Minute
)

// CleanerOption configures a Cleaner.
type CleanerOption func(*Cleaner)

// WithRetention sets the minimum age before published outbox rows are deleted.
func WithRetention(d time.Duration) CleanerOption {
	return func(c *Cleaner) {
		if d > 0 {
			c.retention = d
		}
	}
}

// WithCleanerBatchSize sets the maximum rows deleted per cycle.
func WithCleanerBatchSize(n int) CleanerOption {
	return func(c *Cleaner) {
		if n > 0 {
			c.batchSize = n
		}
	}
}

// WithCleanerInterval sets the interval between cleanup ticks in Run.
func WithCleanerInterval(d time.Duration) CleanerOption {
	return func(c *Cleaner) {
		if d > 0 {
			c.interval = d
		}
	}
}

// WithCleanerLogger injects a structured logger.
func WithCleanerLogger(l *slog.Logger) CleanerOption {
	return func(c *Cleaner) {
		if l != nil {
			c.log = l
		}
	}
}

// Cleaner deletes expired published outbox rows in bounded batches.
type Cleaner struct {
	pool      *pgxpool.Pool
	retention time.Duration
	batchSize int
	interval  time.Duration
	log       *slog.Logger
}

// NewCleaner constructs a Cleaner with 24h retention and 1000-row batches by default.
func NewCleaner(pool *pgxpool.Pool, opts ...CleanerOption) *Cleaner {
	c := &Cleaner{
		pool:      pool,
		retention: defaultCleanerRetention,
		batchSize: defaultCleanerBatchSize,
		interval:  defaultCleanerInterval,
		log:       slog.Default(),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// CleanOnce deletes up to batchSize published rows older than retention.
// Unpublished rows (published_at IS NULL) are never touched.
func (c *Cleaner) CleanOnce(ctx context.Context) (int64, error) {
	tag, err := c.pool.Exec(ctx, `
		DELETE FROM outbox_events
		WHERE id IN (
			SELECT id
			FROM outbox_events
			WHERE published_at IS NOT NULL
			  AND published_at < now() - $1::interval
			ORDER BY id
			LIMIT $2
		)
	`, c.retention.String(), c.batchSize)
	if err != nil {
		return 0, fmt.Errorf("delete expired outbox rows: %w", err)
	}
	return tag.RowsAffected(), nil
}

// Run periodically deletes expired published rows until ctx is cancelled.
func (c *Cleaner) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			for ctx.Err() == nil {
				deleted, err := c.CleanOnce(ctx)
				if err != nil {
					c.log.Error("outbox cleanup failed", "err", err)
					break
				}
				if deleted < int64(c.batchSize) {
					break
				}
			}
		}
	}
}
