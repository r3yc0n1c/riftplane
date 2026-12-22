package outbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
	"github.com/r3yc0n1c/riftplane/internal/storage"
)

const (
	TopicIngestedFast = "docs.ingested.fast"
	TopicIngestedOCR  = "docs.ingested.ocr"
	TopicDLQ          = "docs.dlq"
)

// Store writes documents, outbox events, and DLQ records inside ACID transactions.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store backed by the given pgxpool.Pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// IdempotencyRecord holds the existing document identity for a Tier-1 hit.
type IdempotencyRecord struct {
	DocID          uuid.UUID
	Status         string
	CanonicalDocID *uuid.UUID
}

// IngestRequest describes a claimed PDF ready for transactional commit.
type IngestRequest struct {
	DocID          uuid.UUID
	TenantID       string
	IdempotencyKey string
	DocType        riftplanev1.DocType
	SHA256         string
	S3URI          string
	Lane           storage.Lane
}

// IngestResult describes the committed or deduplicated outcome.
type IngestResult struct {
	DocID          uuid.UUID
	Status         string
	Deduplicated   bool
	CanonicalDocID *uuid.UUID
	AssignedLane   string
}

// CheckIdempotency looks up (tenant_id, idempotency_key) in documents.
func (s *Store) CheckIdempotency(ctx context.Context, tenantID, idempotencyKey string) (IdempotencyRecord, bool, error) {
	var rec IdempotencyRecord
	err := s.pool.QueryRow(ctx, `
		SELECT doc_id, status, canonical_doc_id
		FROM documents
		WHERE tenant_id = $1 AND idempotency_key = $2
	`, tenantID, idempotencyKey).Scan(&rec.DocID, &rec.Status, &rec.CanonicalDocID)
	if errors.Is(err, pgx.ErrNoRows) {
		return IdempotencyRecord{}, false, nil
	}
	if err != nil {
		return IdempotencyRecord{}, false, fmt.Errorf("check idempotency: %w", err)
	}
	return rec, true, nil
}

// CommitIngestedDocument atomically persists the document and its outbox/DLQ records.
func (s *Store) CommitIngestedDocument(ctx context.Context, req IngestRequest) (IngestResult, error) {
	docID := req.DocID
	if docID == uuid.Nil {
		docID = uuid.New()
	}
	traceparent := extractTraceparent(ctx)
	dbDocType := docTypeToDB(req.DocType)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return IngestResult{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Tier-2 content dedup only applies to non-poison uploads.
	var canonicalID *uuid.UUID
	if req.Lane != storage.LanePoisonEncrypted {
		var found uuid.UUID
		err := tx.QueryRow(ctx, `
			SELECT doc_id
			FROM documents
			WHERE tenant_id = $1 AND sha256 = $2 AND status = 'VALIDATED'
			LIMIT 1
		`, req.TenantID, req.SHA256).Scan(&found)
		if err == nil {
			canonicalID = &found
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return IngestResult{}, fmt.Errorf("tier-2 dedup lookup: %w", err)
		}
	}

	status := "INGESTED"
	assignedLane := "ocr"
	topic := TopicIngestedOCR
	deduplicated := false

	switch {
	case req.Lane == storage.LanePoisonEncrypted:
		status = "QUARANTINED"
		assignedLane = "skipped"
		topic = TopicDLQ
	case canonicalID != nil:
		status = "VALIDATED"
		assignedLane = "skipped"
		deduplicated = true
	case req.Lane == storage.LaneFast:
		assignedLane = "fast"
		topic = TopicIngestedFast
	}

	var insertedID uuid.UUID
	err = tx.QueryRow(ctx, `
		INSERT INTO documents (doc_id, tenant_id, idempotency_key, doc_type, sha256, s3_uri, canonical_doc_id, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING doc_id
	`, docID, req.TenantID, req.IdempotencyKey, dbDocType, req.SHA256, req.S3URI, canonicalID, status).Scan(&insertedID)
	if errors.Is(err, pgx.ErrNoRows) {
		var existing IdempotencyRecord
		err = tx.QueryRow(ctx, `
			SELECT doc_id, status, canonical_doc_id
			FROM documents
			WHERE tenant_id = $1 AND idempotency_key = $2
		`, req.TenantID, req.IdempotencyKey).Scan(&existing.DocID, &existing.Status, &existing.CanonicalDocID)
		if err != nil {
			return IngestResult{}, fmt.Errorf("re-select existing document: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return IngestResult{}, fmt.Errorf("commit tx: %w", err)
		}
		return IngestResult{
			DocID:          existing.DocID,
			Status:         existing.Status,
			Deduplicated:   true,
			CanonicalDocID: existing.CanonicalDocID,
			AssignedLane:   "skipped",
		}, nil
	}
	if err != nil {
		return IngestResult{}, fmt.Errorf("insert document: %w", err)
	}

	if canonicalID == nil {
		var payload []byte
		if req.Lane == storage.LanePoisonEncrypted {
			if _, err := tx.Exec(ctx, `
				INSERT INTO dlq_records (doc_id, tenant_id, attempt_epoch, failure_class, error_reason, source_topic)
				VALUES ($1, $2, 1, 'POISON_PILL', 'encrypted PDF', $3)
			`, insertedID, req.TenantID, TopicDLQ); err != nil {
				return IngestResult{}, fmt.Errorf("insert dlq_record: %w", err)
			}
			payload, err = proto.Marshal(&riftplanev1.DocumentDLQEvent{
				DocId:        insertedID.String(),
				TenantId:     req.TenantID,
				ErrorCode:    "POISON_PILL",
				ErrorMessage: "encrypted PDF",
				S3Uri:        req.S3URI,
				AttemptEpoch: 1,
				Traceparent:  traceparent,
			})
			if err != nil {
				return IngestResult{}, fmt.Errorf("marshal dlq event: %w", err)
			}
		} else {
			payload, err = proto.Marshal(&riftplanev1.DocumentIngestedEvent{
				DocId:        insertedID.String(),
				TenantId:     req.TenantID,
				DocType:      req.DocType,
				S3Uri:        req.S3URI,
				Sha256:       req.SHA256,
				AttemptEpoch: 1,
				AssignedLane: assignedLane,
				Traceparent:  traceparent,
			})
			if err != nil {
				return IngestResult{}, fmt.Errorf("marshal ingested event: %w", err)
			}
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO outbox_events (doc_id, topic, partition_key, payload, trace_context, attempt_epoch)
			VALUES ($1, $2, $3, $4, $5, 1)
		`, insertedID, topic, req.TenantID, payload, traceparent); err != nil {
			return IngestResult{}, fmt.Errorf("insert outbox_event: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return IngestResult{}, fmt.Errorf("commit tx: %w", err)
	}

	return IngestResult{
		DocID:          insertedID,
		Status:         status,
		Deduplicated:   deduplicated,
		CanonicalDocID: canonicalID,
		AssignedLane:   assignedLane,
	}, nil
}

func extractTraceparent(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), sc.TraceFlags().String())
}

func docTypeToDB(dt riftplanev1.DocType) string {
	switch dt {
	case riftplanev1.DocType_DOC_TYPE_GST_INVOICE:
		return "GST_INVOICE"
	case riftplanev1.DocType_DOC_TYPE_DISCOM_BILL:
		return "DISCOM_BILL"
	default:
		return "AUTO"
	}
}
