package main

import (
	"context"
	"errors"
	"io"
	"strconv"
	"time"

	"github.com/google/uuid"
	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
	"github.com/r3yc0n1c/riftplane/internal/aimd"
	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/storage"
	"github.com/r3yc0n1c/riftplane/internal/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	// MaxRecvMsgSize bounds individual gRPC frames (metadata + 64 KiB–1 MiB chunks) safely above chunk size.
	MaxRecvMsgSize = 4 << 20 // 4 MiB
	retryAfterKey  = "retry-after-ms"
)

// Uploader streams PDF bytes to object storage (satisfied by *storage.ClaimCheckUploader).
type Uploader interface {
	Upload(ctx context.Context, tenantID, docID string, now time.Time, r io.Reader) (storage.UploadResult, error)
}

// DocumentStore performs Tier-1 idempotency lookups and transactional commits (satisfied by *outbox.Store).
type DocumentStore interface {
	CheckIdempotency(ctx context.Context, tenantID, idempotencyKey string) (outbox.IdempotencyRecord, bool, error)
	CommitIngestedDocument(ctx context.Context, req outbox.IngestRequest) (outbox.IngestResult, error)
}

// Server implements riftplanev1.IngestionServiceServer.
type Server struct {
	riftplanev1.UnimplementedIngestionServiceServer
	limiter  *aimd.Limiter
	uploader Uploader
	store    DocumentStore
	metrics  *telemetry.Metrics
	now      func() time.Time
}

// SetMetrics attaches a Prometheus collector set shared across gRPC and HTTP paths.
func (s *Server) SetMetrics(m *telemetry.Metrics) {
	s.metrics = m
}

func (s *Server) updateAIMDGauges() {
	if s.metrics != nil {
		s.metrics.SetAIMDStats(s.limiter.Limit(), s.limiter.Inflight(), s.limiter.RTTGradient())
	}
}

func (s *Server) recordRequest(tenant, lane, code string, start time.Time) {
	if s.metrics != nil {
		s.metrics.RecordRequest(tenant, lane, code, time.Since(start))
	}
}

func (s *Server) recordShed(tenant, reason, code string, start time.Time) {
	if s.metrics != nil {
		s.metrics.RecordShed(tenant, reason)
		s.metrics.RecordRequest(tenant, "none", code, time.Since(start))
		s.updateAIMDGauges()
	}
}

// NewServer creates a gateway IngestionServiceServer.
func NewServer(limiter *aimd.Limiter, uploader Uploader, store DocumentStore) *Server {
	return &Server{
		limiter:  limiter,
		uploader: uploader,
		store:    store,
		now:      time.Now,
	}
}

// NewGRPCServer builds a gRPC server with IngestionService, health.v1, and safe MaxRecvMsgSize.
func NewGRPCServer(srv *Server) *grpc.Server {
	gs := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.MaxRecvMsgSize(MaxRecvMsgSize),
	)
	riftplanev1.RegisterIngestionServiceServer(gs, srv)

	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus(riftplanev1.IngestionService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(gs, hs)
	return gs
}

type uploadOutcome struct {
	res storage.UploadResult
	err error
}

// IngestDocument enforces strict admission, deduplication, streaming upload, and transactional commit order.
func (s *Server) IngestDocument(stream grpc.ClientStreamingServer[riftplanev1.IngestDocumentRequest, riftplanev1.IngestDocumentResponse]) error {
	start := time.Now()
	ctx := stream.Context()

	// 1. Read Frame 1 (DocumentMetadata) and validate required identity fields.
	first, err := stream.Recv()
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "receive metadata frame: %v", err)
	}
	meta := first.GetMetadata()
	if meta == nil || meta.GetTenantId() == "" || meta.GetIdempotencyKey() == "" {
		return status.Error(codes.InvalidArgument, "first frame must be metadata with non-empty tenant_id and idempotency_key")
	}

	tenantID := meta.GetTenantId()
	idempotencyKey := meta.GetIdempotencyKey()

	// 2. Acquire AIMD slot BEFORE reading any binary chunk frames.
	release, retryAfter, ok := s.limiter.Acquire(tenantID)
	if !ok {
		s.recordShed(tenantID, "limit", codes.ResourceExhausted.String(), start)
		stream.SetTrailer(metadata.Pairs(retryAfterKey, strconv.FormatInt(retryAfter.Milliseconds(), 10)))
		return status.Error(codes.ResourceExhausted, "server busy; retry after backoff")
	}
	var releaseErr error
	defer func() {
		release(releaseErr)
		s.updateAIMDGauges()
	}()
	s.updateAIMDGauges()

	// 3. Tier-1 idempotency check BEFORE opening a MinIO upload stream.
	rec, found, err := s.store.CheckIdempotency(ctx, tenantID, idempotencyKey)
	if err != nil {
		releaseErr = err
		s.recordRequest(tenantID, "none", codes.Internal.String(), start)
		return status.Errorf(codes.Internal, "check idempotency: %v", err)
	}
	if found {
		canonical := ""
		if rec.CanonicalDocID != nil {
			canonical = rec.CanonicalDocID.String()
		}
		s.recordRequest(tenantID, "skipped", codes.OK.String(), start)
		return stream.SendAndClose(&riftplanev1.IngestDocumentResponse{
			DocId:          rec.DocID.String(),
			Status:         rec.Status,
			Deduplicated:   true,
			CanonicalDocId: canonical,
			AssignedLane:   "skipped",
		})
	}

	// 4. Stream subsequent chunk frames through io.Pipe() into ClaimCheckUploader.
	docID := uuid.New()
	pr, pw := io.Pipe()
	uploadCtx, cancelUpload := context.WithCancel(ctx)
	defer cancelUpload()

	outcomeCh := make(chan uploadOutcome, 1)
	go func() {
		upSpanCtx, upSpan := otel.Tracer("gateway").Start(uploadCtx, "claimcheck.upload")
		res, upErr := s.uploader.Upload(upSpanCtx, tenantID, docID.String(), s.now(), pr)
		upSpan.End()
		_ = pr.CloseWithError(upErr)
		outcomeCh <- uploadOutcome{res: res, err: upErr}
	}()

	var streamErr error
	for {
		frame, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			_ = pw.Close()
			break
		}
		if recvErr != nil {
			cancelUpload()
			_ = pw.CloseWithError(recvErr)
			<-outcomeCh
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			return status.Errorf(codes.Canceled, "client stream aborted: %v", recvErr)
		}
		chunkPayload, isChunk := frame.GetPayload().(*riftplanev1.IngestDocumentRequest_Chunk)
		if !isChunk {
			cancelUpload()
			_ = pw.CloseWithError(errors.New("expected chunk frame"))
			<-outcomeCh
			return status.Error(codes.InvalidArgument, "expected chunk frame after metadata")
		}
		if _, werr := pw.Write(chunkPayload.Chunk); werr != nil {
			streamErr = werr
			break
		}
	}

	outcome := <-outcomeCh
	if outcome.err != nil {
		if errors.Is(outcome.err, storage.ErrNotPDF) || errors.Is(outcome.err, storage.ErrPayloadTooLarge) {
			s.recordRequest(tenantID, "none", codes.InvalidArgument.String(), start)
			return status.Errorf(codes.InvalidArgument, "invalid PDF upload: %v", outcome.err)
		}
		if ctx.Err() != nil {
			st := status.FromContextError(ctx.Err())
			s.recordRequest(tenantID, "none", st.Code().String(), start)
			return st.Err()
		}
		releaseErr = outcome.err
		s.recordRequest(tenantID, "none", codes.Internal.String(), start)
		return status.Errorf(codes.Internal, "upload failed: %v", outcome.err)
	}
	if streamErr != nil {
		releaseErr = streamErr
		s.recordRequest(tenantID, "none", codes.Internal.String(), start)
		return status.Errorf(codes.Internal, "stream write failed: %v", streamErr)
	}

	// 5. Commit atomically via outbox.Store; AIMD slot releases via defer with measured RTT.
	commitCtx, commitSpan := otel.Tracer("gateway").Start(ctx, "postgres.outbox_commit")
	res, err := s.store.CommitIngestedDocument(commitCtx, outbox.IngestRequest{
		DocID:          docID,
		TenantID:       tenantID,
		IdempotencyKey: idempotencyKey,
		DocType:        meta.GetDocType(),
		SHA256:         outcome.res.SHA256,
		S3URI:          outcome.res.S3URI,
		Lane:           outcome.res.Lane,
	})
	commitSpan.End()
	if err != nil {
		releaseErr = err
		s.recordRequest(tenantID, "none", codes.Internal.String(), start)
		return status.Errorf(codes.Internal, "commit document: %v", err)
	}

	canonical := ""
	if res.CanonicalDocID != nil {
		canonical = res.CanonicalDocID.String()
	}
	s.recordRequest(tenantID, res.AssignedLane, codes.OK.String(), start)
	return stream.SendAndClose(&riftplanev1.IngestDocumentResponse{
		DocId:          res.DocID.String(),
		Status:         res.Status,
		Deduplicated:   res.Deduplicated,
		CanonicalDocId: canonical,
		AssignedLane:   res.AssignedLane,
	})
}
