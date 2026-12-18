-- +goose Up
CREATE TABLE documents (
    doc_id           UUID PRIMARY KEY,
    tenant_id        TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL,
    doc_type         TEXT NOT NULL CHECK (doc_type IN ('GST_INVOICE', 'DISCOM_BILL', 'AUTO')),
    sha256           CHAR(64) NOT NULL,
    s3_uri           TEXT NOT NULL,
    canonical_doc_id UUID NULL REFERENCES documents(doc_id),
    status           TEXT NOT NULL CHECK (status IN ('INGESTED', 'VALIDATED', 'NEEDS_REVIEW', 'QUARANTINED')),
    attempt_epoch    INT NOT NULL DEFAULT 1,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX idx_documents_tenant_sha256_validated
    ON documents (tenant_id, sha256)
    WHERE status = 'VALIDATED';

CREATE TABLE outbox_events (
    id            BIGSERIAL PRIMARY KEY,
    doc_id        UUID NOT NULL REFERENCES documents(doc_id),
    topic         TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    payload       BYTEA NOT NULL,
    trace_context TEXT NOT NULL,
    attempt_epoch INT NOT NULL DEFAULT 1,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ NULL
);

CREATE INDEX idx_outbox_unpublished
    ON outbox_events (id)
    WHERE published_at IS NULL;

CREATE TABLE extraction_results (
    doc_id           UUID PRIMARY KEY REFERENCES documents(doc_id),
    tenant_id        TEXT NOT NULL,
    attempt_epoch    INT NOT NULL,
    detected_type    TEXT NOT NULL CHECK (detected_type IN ('GST_INVOICE', 'DISCOM_BILL')),
    extracted_json   JSONB NOT NULL,
    violation_codes  TEXT[] NOT NULL DEFAULT '{}',
    parser_version   TEXT NOT NULL,
    processed_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE dlq_records (
    id              BIGSERIAL PRIMARY KEY,
    doc_id          UUID NOT NULL REFERENCES documents(doc_id),
    tenant_id       TEXT NOT NULL,
    attempt_epoch   INT NOT NULL,
    failure_class   TEXT NOT NULL CHECK (failure_class IN ('POISON_PILL', 'TRANSIENT_EXHAUSTED')),
    error_reason    TEXT NOT NULL,
    source_topic    TEXT NOT NULL,
    replayed_at     TIMESTAMPTZ NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION notify_outbox_event() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('outbox_wakeup', '');
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER trg_outbox_notify
    AFTER INSERT ON outbox_events
    FOR EACH STATEMENT EXECUTE FUNCTION notify_outbox_event();

-- +goose Down
DROP TRIGGER IF EXISTS trg_outbox_notify ON outbox_events;
DROP FUNCTION IF EXISTS notify_outbox_event();
DROP TABLE IF EXISTS dlq_records;
DROP TABLE IF EXISTS extraction_results;
DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS documents;
