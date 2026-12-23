package dlq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
)

var (
	// ErrNotReplayable is returned when a document has no un-replayed DLQ record.
	ErrNotReplayable = errors.New("document is not replayable")
	// ErrNotFound is returned when a requested document does not exist.
	ErrNotFound = errors.New("document not found")
)

const (
	TopicIngestedFast = "docs.ingested.fast"
	TopicIngestedOCR  = "docs.ingested.ocr"
	TopicDLQ          = "docs.dlq"

	FailurePoisonPill         = "POISON_PILL"
	FailureTransientExhausted = "TRANSIENT_EXHAUSTED"
)

// Store manages DLQ quarantine, replay, and epoch-fenced extraction commits.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store backed by the given pgxpool.Pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// QuarantineParams describes a document being moved to the DLQ.
type QuarantineParams struct {
	DocID        uuid.UUID
	TenantID     string
	AttemptEpoch int
	FailureClass string
	ErrorReason  string
	SourceTopic  string
	S3URI        string
}

// QuarantineDocument atomically records a DLQ entry, marks the document QUARANTINED,
// and enqueues a DocumentDLQEvent on docs.dlq via the transactional outbox.
func (s *Store) QuarantineDocument(ctx context.Context, p QuarantineParams) error {
	traceparent := extractTraceparent(ctx)

	payload, err := proto.Marshal(&riftplanev1.DocumentDLQEvent{
		DocId:        p.DocID.String(),
		TenantId:     p.TenantID,
		ErrorCode:    p.FailureClass,
		ErrorMessage: p.ErrorReason,
		S3Uri:        p.S3URI,
		AttemptEpoch: int32(p.AttemptEpoch),
		Traceparent:  traceparent,
	})
	if err != nil {
		return fmt.Errorf("marshal dlq event: %w", err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		INSERT INTO dlq_records (doc_id, tenant_id, attempt_epoch, failure_class, error_reason, source_topic)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, p.DocID, p.TenantID, p.AttemptEpoch, p.FailureClass, p.ErrorReason, p.SourceTopic); err != nil {
		return fmt.Errorf("insert dlq_record: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE documents
		SET status = 'QUARANTINED', updated_at = now()
		WHERE doc_id = $1
	`, p.DocID); err != nil {
		return fmt.Errorf("update document status: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox_events (doc_id, topic, partition_key, payload, trace_context, attempt_epoch)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, p.DocID, TopicDLQ, p.TenantID, payload, traceparent, p.AttemptEpoch); err != nil {
		return fmt.Errorf("insert outbox_event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

// ExtractionResultParams describes a worker's extraction output to commit.
type ExtractionResultParams struct {
	DocID          uuid.UUID
	TenantID       string
	AttemptEpoch   int
	DetectedType   string
	ExtractedJSON  json.RawMessage
	ViolationCodes []string
	ParserVersion  string
}

// UpsertExtractionResult commits extraction output using monotonic attempt_epoch fencing.
// It returns fenced=true when a stale write is rejected.
func (s *Store) UpsertExtractionResult(ctx context.Context, p ExtractionResultParams) (bool, error) {
	violations := p.ViolationCodes
	if violations == nil {
		violations = []string{}
	}
	docStatus := "VALIDATED"
	if len(violations) > 0 {
		docStatus = "NEEDS_REVIEW"
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		INSERT INTO extraction_results (doc_id, tenant_id, attempt_epoch, detected_type, extracted_json, violation_codes, parser_version)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (doc_id) DO UPDATE
		SET attempt_epoch = EXCLUDED.attempt_epoch,
		    extracted_json = EXCLUDED.extracted_json,
		    violation_codes = EXCLUDED.violation_codes,
		    parser_version = EXCLUDED.parser_version,
		    processed_at = now()
		WHERE extraction_results.attempt_epoch <= EXCLUDED.attempt_epoch
	`, p.DocID, p.TenantID, p.AttemptEpoch, p.DetectedType, p.ExtractedJSON, violations, p.ParserVersion)
	if err != nil {
		return false, fmt.Errorf("upsert extraction_results: %w", err)
	}
	if tag.RowsAffected() == 0 {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit tx: %w", err)
		}
		return true, nil
	}

	if _, err := tx.Exec(ctx, `
		UPDATE documents
		SET status = $2, updated_at = now()
		WHERE doc_id = $1 AND attempt_epoch <= $3
	`, p.DocID, docStatus, p.AttemptEpoch); err != nil {
		return false, fmt.Errorf("update document status: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit tx: %w", err)
	}
	return false, nil
}

// DLQFilter configures ListDLQ filtering.
type DLQFilter struct {
	TenantID     string
	FailureClass string
	PendingOnly  bool
	Limit        int
}

// DLQRecord mirrors a row from dlq_records.
type DLQRecord struct {
	ID           int64
	DocID        uuid.UUID
	TenantID     string
	AttemptEpoch int
	FailureClass string
	ErrorReason  string
	SourceTopic  string
	ReplayedAt   *time.Time
	CreatedAt    time.Time
}

// ExtractionSummary holds the latest extraction_results row for a document.
type ExtractionSummary struct {
	AttemptEpoch   int
	DetectedType   string
	ExtractedJSON  json.RawMessage
	ViolationCodes []string
	ParserVersion  string
	ProcessedAt    time.Time
}

// DLQInspection returns document metadata, DLQ history, and latest extraction result.
type DLQInspection struct {
	DocID        uuid.UUID
	TenantID     string
	DocType      string
	Status       string
	AttemptEpoch int
	S3URI        string
	SHA256       string
	History      []DLQRecord
	Extraction   *ExtractionSummary
}

// ListDLQ queries dlq_records with optional TenantID, FailureClass, PendingOnly, and Limit filters.
func (s *Store) ListDLQ(ctx context.Context, f DLQFilter) ([]DLQRecord, error) {
	var where []string
	var args []any
	argIdx := 1

	if f.TenantID != "" {
		where = append(where, fmt.Sprintf("tenant_id = $%d", argIdx))
		args = append(args, f.TenantID)
		argIdx++
	}
	if f.FailureClass != "" {
		where = append(where, fmt.Sprintf("failure_class = $%d", argIdx))
		args = append(args, f.FailureClass)
		argIdx++
	}
	if f.PendingOnly {
		where = append(where, "replayed_at IS NULL")
	}

	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}

	query := `SELECT id, doc_id, tenant_id, attempt_epoch, failure_class, error_reason, source_topic, replayed_at, created_at FROM dlq_records`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += fmt.Sprintf(" ORDER BY id DESC LIMIT $%d", argIdx)
	args = append(args, limit)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list dlq: %w", err)
	}
	defer rows.Close()

	var records []DLQRecord
	for rows.Next() {
		var r DLQRecord
		if err := rows.Scan(&r.ID, &r.DocID, &r.TenantID, &r.AttemptEpoch, &r.FailureClass, &r.ErrorReason, &r.SourceTopic, &r.ReplayedAt, &r.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan dlq record: %w", err)
		}
		records = append(records, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dlq records: %w", err)
	}
	return records, nil
}

// InspectDLQ returns document metadata, DLQ history, and latest extraction result if any.
func (s *Store) InspectDLQ(ctx context.Context, docID uuid.UUID) (DLQInspection, error) {
	var out DLQInspection
	err := s.pool.QueryRow(ctx, `
		SELECT doc_id, tenant_id, doc_type, status, attempt_epoch, s3_uri, sha256
		FROM documents
		WHERE doc_id = $1
	`, docID).Scan(&out.DocID, &out.TenantID, &out.DocType, &out.Status, &out.AttemptEpoch, &out.S3URI, &out.SHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return DLQInspection{}, ErrNotFound
	}
	if err != nil {
		return DLQInspection{}, fmt.Errorf("query document: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, doc_id, tenant_id, attempt_epoch, failure_class, error_reason, source_topic, replayed_at, created_at
		FROM dlq_records
		WHERE doc_id = $1
		ORDER BY id DESC
	`, docID)
	if err != nil {
		return DLQInspection{}, fmt.Errorf("query dlq history: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var r DLQRecord
		if err := rows.Scan(&r.ID, &r.DocID, &r.TenantID, &r.AttemptEpoch, &r.FailureClass, &r.ErrorReason, &r.SourceTopic, &r.ReplayedAt, &r.CreatedAt); err != nil {
			return DLQInspection{}, fmt.Errorf("scan dlq history: %w", err)
		}
		out.History = append(out.History, r)
	}
	if err := rows.Err(); err != nil {
		return DLQInspection{}, fmt.Errorf("iterate dlq history: %w", err)
	}

	var ext ExtractionSummary
	err = s.pool.QueryRow(ctx, `
		SELECT attempt_epoch, detected_type, extracted_json, violation_codes, parser_version, processed_at
		FROM extraction_results
		WHERE doc_id = $1
	`, docID).Scan(&ext.AttemptEpoch, &ext.DetectedType, &ext.ExtractedJSON, &ext.ViolationCodes, &ext.ParserVersion, &ext.ProcessedAt)
	if err == nil {
		out.Extraction = &ext
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return DLQInspection{}, fmt.Errorf("query extraction_results: %w", err)
	}

	return out, nil
}

// ReplayDocument atomically bumps attempt_epoch, resets status to INGESTED, marks pending
// dlq_records as replayed, and enqueues a fresh DocumentIngestedEvent to targetTopic.
func (s *Store) ReplayDocument(ctx context.Context, docID uuid.UUID, targetTopic string) (int, error) {
	if targetTopic != TopicIngestedFast && targetTopic != TopicIngestedOCR {
		return 0, fmt.Errorf("invalid target topic %q", targetTopic)
	}
	assignedLane := "ocr"
	if targetTopic == TopicIngestedFast {
		assignedLane = "fast"
	}
	traceparent := extractTraceparent(ctx)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var tenantID, docType, sha256, s3URI string
	var attemptEpoch int
	err = tx.QueryRow(ctx, `
		SELECT tenant_id, doc_type, sha256, s3_uri, attempt_epoch
		FROM documents
		WHERE doc_id = $1
		FOR UPDATE
	`, docID).Scan(&tenantID, &docType, &sha256, &s3URI, &attemptEpoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("lock document: %w", err)
	}

	tag, err := tx.Exec(ctx, `
		UPDATE dlq_records
		SET replayed_at = now()
		WHERE doc_id = $1 AND replayed_at IS NULL
	`, docID)
	if err != nil {
		return 0, fmt.Errorf("mark dlq replayed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return 0, ErrNotReplayable
	}

	newEpoch := attemptEpoch + 1
	if _, err := tx.Exec(ctx, `
		UPDATE documents
		SET attempt_epoch = $2, status = 'INGESTED', updated_at = now()
		WHERE doc_id = $1
	`, docID, newEpoch); err != nil {
		return 0, fmt.Errorf("bump document epoch: %w", err)
	}

	payload, err := proto.Marshal(&riftplanev1.DocumentIngestedEvent{
		DocId:        docID.String(),
		TenantId:     tenantID,
		DocType:      dbDocTypeToProto(docType),
		S3Uri:        s3URI,
		Sha256:       sha256,
		AttemptEpoch: int32(newEpoch),
		AssignedLane: assignedLane,
		Traceparent:  traceparent,
	})
	if err != nil {
		return 0, fmt.Errorf("marshal ingested event: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox_events (doc_id, topic, partition_key, payload, trace_context, attempt_epoch)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, docID, targetTopic, tenantID, payload, traceparent, newEpoch); err != nil {
		return 0, fmt.Errorf("insert outbox_event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit tx: %w", err)
	}
	return newEpoch, nil
}

func dbDocTypeToProto(dt string) riftplanev1.DocType {
	switch dt {
	case "GST_INVOICE":
		return riftplanev1.DocType_DOC_TYPE_GST_INVOICE
	case "DISCOM_BILL":
		return riftplanev1.DocType_DOC_TYPE_DISCOM_BILL
	default:
		return riftplanev1.DocType_DOC_TYPE_AUTO
	}
}

func extractTraceparent(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), sc.TraceFlags().String())
}
