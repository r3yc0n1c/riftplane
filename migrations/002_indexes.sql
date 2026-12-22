-- +goose Up
CREATE INDEX idx_outbox_published_at ON outbox_events (published_at) WHERE published_at IS NOT NULL;
CREATE INDEX idx_dlq_pending ON dlq_records (tenant_id, id) WHERE replayed_at IS NULL;
CREATE INDEX idx_dlq_doc_id ON dlq_records (doc_id);

-- +goose Down
DROP INDEX IF EXISTS idx_dlq_doc_id;
DROP INDEX IF EXISTS idx_dlq_pending;
DROP INDEX IF EXISTS idx_outbox_published_at;
