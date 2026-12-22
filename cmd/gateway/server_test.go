package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
	"github.com/r3yc0n1c/riftplane/internal/aimd"
	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/storage"
	"github.com/r3yc0n1c/riftplane/internal/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const bufSize = 1024 * 1024

type mockUploader struct {
	fn func(ctx context.Context, tenantID, docID string, now time.Time, r io.Reader) (storage.UploadResult, error)
}

func (m *mockUploader) Upload(ctx context.Context, tenantID, docID string, now time.Time, r io.Reader) (storage.UploadResult, error) {
	return m.fn(ctx, tenantID, docID, now, r)
}

type mockStore struct {
	checkFn  func(ctx context.Context, tenantID, idempotencyKey string) (outbox.IdempotencyRecord, bool, error)
	commitFn func(ctx context.Context, req outbox.IngestRequest) (outbox.IngestResult, error)
}

func (m *mockStore) CheckIdempotency(ctx context.Context, tenantID, idempotencyKey string) (outbox.IdempotencyRecord, bool, error) {
	return m.checkFn(ctx, tenantID, idempotencyKey)
}

func (m *mockStore) CommitIngestedDocument(ctx context.Context, req outbox.IngestRequest) (outbox.IngestResult, error) {
	return m.commitFn(ctx, req)
}

func startTestServer(t *testing.T, srv *Server) (riftplanev1.IngestionServiceClient, func()) {
	t.Helper()
	lis := bufconn.Listen(bufSize)
	gs := NewGRPCServer(srv)
	go func() {
		_ = gs.Serve(lis)
	}()

	conn, err := grpc.NewClient(
		"passthrough://bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}

	cleanup := func() {
		_ = conn.Close()
		gs.GracefulStop()
		_ = lis.Close()
	}
	return riftplanev1.NewIngestionServiceClient(conn), cleanup
}

func TestIngestDocument_HappyPath(t *testing.T) {
	docID := uuid.New()
	var uploaded bytes.Buffer
	var committed outbox.IngestRequest

	uploader := &mockUploader{
		fn: func(ctx context.Context, tenantID, id string, _ time.Time, r io.Reader) (storage.UploadResult, error) {
			h := sha256.New()
			if _, err := io.Copy(io.MultiWriter(&uploaded, h), r); err != nil {
				return storage.UploadResult{}, err
			}
			return storage.UploadResult{
				S3URI:     "s3://riftplane-raw/" + tenantID + "/2026-12/" + id + ".pdf",
				SHA256:    hex.EncodeToString(h.Sum(nil)),
				SizeBytes: int64(uploaded.Len()),
				Lane:      storage.LaneFast,
			}, nil
		},
	}

	store := &mockStore{
		checkFn: func(context.Context, string, string) (outbox.IdempotencyRecord, bool, error) {
			return outbox.IdempotencyRecord{}, false, nil
		},
		commitFn: func(_ context.Context, req outbox.IngestRequest) (outbox.IngestResult, error) {
			committed = req
			return outbox.IngestResult{
				DocID:        docID,
				Status:       "INGESTED",
				Deduplicated: false,
				AssignedLane: "fast",
			}, nil
		},
	}

	limiter := aimd.NewLimiter()
	srv := NewServer(limiter, uploader, store)
	client, cleanup := startTestServer(t, srv)
	defer cleanup()

	stream, err := client.IngestDocument(context.Background())
	if err != nil {
		t.Fatalf("IngestDocument: %v", err)
	}

	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Metadata{
			Metadata: &riftplanev1.DocumentMetadata{
				TenantId:       "tenant-a",
				IdempotencyKey: "key-1",
				DocType:        riftplanev1.DocType_DOC_TYPE_GST_INVOICE,
				Filename:       "inv.pdf",
			},
		},
	}); err != nil {
		t.Fatalf("send metadata: %v", err)
	}

	payload := append([]byte("%PDF-1.7 /Font "), bytes.Repeat([]byte("A"), 140*1024)...)
	const chunkSize = 64 * 1024
	for off := 0; off < len(payload); off += chunkSize {
		end := min(off+chunkSize, len(payload))
		if err := stream.Send(&riftplanev1.IngestDocumentRequest{
			Payload: &riftplanev1.IngestDocumentRequest_Chunk{
				Chunk: payload[off:end],
			},
		}); err != nil {
			t.Fatalf("send chunk: %v", err)
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("CloseAndRecv: %v", err)
	}

	if resp.GetDocId() != docID.String() {
		t.Fatalf("doc_id = %q, want %q", resp.GetDocId(), docID.String())
	}
	if resp.GetStatus() != "INGESTED" {
		t.Fatalf("status = %q, want INGESTED", resp.GetStatus())
	}
	if resp.GetAssignedLane() != "fast" {
		t.Fatalf("assigned_lane = %q, want fast", resp.GetAssignedLane())
	}
	if resp.GetDeduplicated() {
		t.Fatalf("deduplicated = true, want false")
	}
	if !bytes.Equal(uploaded.Bytes(), payload) {
		t.Fatalf("uploaded bytes mismatch: got %d want %d", uploaded.Len(), len(payload))
	}
	if committed.TenantID != "tenant-a" || committed.IdempotencyKey != "key-1" {
		t.Fatalf("unexpected commit request: %+v", committed)
	}
	if limiter.Inflight() != 0 {
		t.Fatalf("inflight = %d, want 0", limiter.Inflight())
	}
}

func TestIngestDocument_PreBodyBackpressureShedding(t *testing.T) {
	var uploadCalls atomic.Int32
	limiter := aimd.NewLimiter()
	limiter.SetTenantCap("tenant-busy", 1)
	release, _, ok := limiter.Acquire("tenant-busy")
	if !ok {
		t.Fatal("expected initial acquire to succeed")
	}
	defer release(nil)

	uploader := &mockUploader{
		fn: func(context.Context, string, string, time.Time, io.Reader) (storage.UploadResult, error) {
			uploadCalls.Add(1)
			return storage.UploadResult{}, nil
		},
	}
	store := &mockStore{
		checkFn: func(context.Context, string, string) (outbox.IdempotencyRecord, bool, error) {
			t.Fatal("CheckIdempotency must not be called when AIMD rejects")
			return outbox.IdempotencyRecord{}, false, nil
		},
		commitFn: func(context.Context, outbox.IngestRequest) (outbox.IngestResult, error) {
			t.Fatal("CommitIngestedDocument must not be called when AIMD rejects")
			return outbox.IngestResult{}, nil
		},
	}

	srv := NewServer(limiter, uploader, store)
	client, cleanup := startTestServer(t, srv)
	defer cleanup()

	stream, err := client.IngestDocument(context.Background())
	if err != nil {
		t.Fatalf("IngestDocument: %v", err)
	}
	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Metadata{
			Metadata: &riftplanev1.DocumentMetadata{
				TenantId:       "tenant-busy",
				IdempotencyKey: "key-shed",
			},
		},
	}); err != nil {
		t.Fatalf("send metadata: %v", err)
	}

	_, err = stream.CloseAndRecv()
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("code = %v, want ResourceExhausted (err=%v)", status.Code(err), err)
	}
	trailer := stream.Trailer()
	if vals := trailer.Get("retry-after-ms"); len(vals) == 0 || vals[0] == "" {
		t.Fatalf("expected non-empty retry-after-ms trailer, got %v", trailer)
	}
	if uploadCalls.Load() != 0 {
		t.Fatalf("uploadCalls = %d, want 0", uploadCalls.Load())
	}
}

func TestIngestDocument_Tier1IdempotencyShortCircuit(t *testing.T) {
	existingID := uuid.New()
	var uploadCalls atomic.Int32
	var commitCalls atomic.Int32

	uploader := &mockUploader{
		fn: func(context.Context, string, string, time.Time, io.Reader) (storage.UploadResult, error) {
			uploadCalls.Add(1)
			return storage.UploadResult{}, nil
		},
	}
	store := &mockStore{
		checkFn: func(context.Context, string, string) (outbox.IdempotencyRecord, bool, error) {
			return outbox.IdempotencyRecord{
				DocID:  existingID,
				Status: "VALIDATED",
			}, true, nil
		},
		commitFn: func(context.Context, outbox.IngestRequest) (outbox.IngestResult, error) {
			commitCalls.Add(1)
			return outbox.IngestResult{}, nil
		},
	}

	limiter := aimd.NewLimiter()
	srv := NewServer(limiter, uploader, store)
	client, cleanup := startTestServer(t, srv)
	defer cleanup()

	stream, err := client.IngestDocument(context.Background())
	if err != nil {
		t.Fatalf("IngestDocument: %v", err)
	}
	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Metadata{
			Metadata: &riftplanev1.DocumentMetadata{
				TenantId:       "tenant-a",
				IdempotencyKey: "key-dup",
			},
		},
	}); err != nil {
		t.Fatalf("send metadata: %v", err)
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("CloseAndRecv: %v", err)
	}
	if !resp.GetDeduplicated() {
		t.Fatalf("deduplicated = false, want true")
	}
	if resp.GetDocId() != existingID.String() {
		t.Fatalf("doc_id = %q, want %q", resp.GetDocId(), existingID.String())
	}
	if resp.GetStatus() != "VALIDATED" {
		t.Fatalf("status = %q, want VALIDATED", resp.GetStatus())
	}
	if uploadCalls.Load() != 0 {
		t.Fatalf("uploadCalls = %d, want 0", uploadCalls.Load())
	}
	if commitCalls.Load() != 0 {
		t.Fatalf("commitCalls = %d, want 0", commitCalls.Load())
	}
	if limiter.Inflight() != 0 {
		t.Fatalf("inflight = %d, want 0", limiter.Inflight())
	}
}

func TestIngestDocument_AbortedClientStream(t *testing.T) {
	uploadStarted := make(chan struct{})
	uploadCanceled := make(chan struct{})
	var commitCalls atomic.Int32

	uploader := &mockUploader{
		fn: func(ctx context.Context, _, _ string, _ time.Time, r io.Reader) (storage.UploadResult, error) {
			close(uploadStarted)
			buf := make([]byte, 4096)
			for {
				_, err := r.Read(buf)
				if err != nil {
					close(uploadCanceled)
					return storage.UploadResult{}, err
				}
				if ctx.Err() != nil {
					close(uploadCanceled)
					return storage.UploadResult{}, ctx.Err()
				}
			}
		},
	}
	store := &mockStore{
		checkFn: func(context.Context, string, string) (outbox.IdempotencyRecord, bool, error) {
			return outbox.IdempotencyRecord{}, false, nil
		},
		commitFn: func(context.Context, outbox.IngestRequest) (outbox.IngestResult, error) {
			commitCalls.Add(1)
			return outbox.IngestResult{}, nil
		},
	}

	limiter := aimd.NewLimiter()
	srv := NewServer(limiter, uploader, store)
	client, cleanup := startTestServer(t, srv)
	defer cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	stream, err := client.IngestDocument(ctx)
	if err != nil {
		t.Fatalf("IngestDocument: %v", err)
	}
	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Metadata{
			Metadata: &riftplanev1.DocumentMetadata{
				TenantId:       "tenant-a",
				IdempotencyKey: "key-abort",
			},
		},
	}); err != nil {
		t.Fatalf("send metadata: %v", err)
	}
	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Chunk{
			Chunk: []byte("%PDF-1.7 partial"),
		},
	}); err != nil {
		t.Fatalf("send chunk: %v", err)
	}

	<-uploadStarted
	cancel()

	select {
	case <-uploadCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for upload cancellation")
	}

	deadline := time.Now().Add(2 * time.Second)
	for limiter.Inflight() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if limiter.Inflight() != 0 {
		t.Fatalf("inflight = %d, want 0", limiter.Inflight())
	}
	if commitCalls.Load() != 0 {
		t.Fatalf("commitCalls = %d, want 0", commitCalls.Load())
	}
}

func TestIngestDocument_RecordsMetricsOnHappyPath(t *testing.T) {
	uploader := &mockUploader{
		fn: func(_ context.Context, tenantID, id string, _ time.Time, r io.Reader) (storage.UploadResult, error) {
			n, _ := io.Copy(io.Discard, r)
			return storage.UploadResult{
				S3URI:     "s3://riftplane-raw/" + tenantID + "/2026-12/" + id + ".pdf",
				SHA256:    strings.Repeat("b", 64),
				SizeBytes: n,
				Lane:      storage.LaneFast,
			}, nil
		},
	}
	store := &mockStore{
		checkFn: func(context.Context, string, string) (outbox.IdempotencyRecord, bool, error) {
			return outbox.IdempotencyRecord{}, false, nil
		},
		commitFn: func(_ context.Context, req outbox.IngestRequest) (outbox.IngestResult, error) {
			return outbox.IngestResult{DocID: req.DocID, Status: "INGESTED", AssignedLane: "fast"}, nil
		},
	}

	metrics := telemetry.NewMetrics(prometheus.NewRegistry())
	srv := NewServer(aimd.NewLimiter(), uploader, store)
	srv.SetMetrics(metrics)
	client, cleanup := startTestServer(t, srv)
	defer cleanup()

	stream, err := client.IngestDocument(context.Background())
	if err != nil {
		t.Fatalf("IngestDocument: %v", err)
	}
	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Metadata{
			Metadata: &riftplanev1.DocumentMetadata{
				TenantId:       "tenant-grpc",
				IdempotencyKey: "key-metrics-1",
			},
		},
	}); err != nil {
		t.Fatalf("send metadata: %v", err)
	}
	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Chunk{
			Chunk: []byte("%PDF-1.7 grpc"),
		},
	}); err != nil {
		t.Fatalf("send chunk: %v", err)
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		t.Fatalf("CloseAndRecv: %v", err)
	}

	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()

	want := []string{
		`riftplane_gateway_requests_total{code="OK",lane="fast",tenant="tenant-grpc"} 1`,
		`riftplane_gateway_request_duration_seconds_count 1`,
		`riftplane_aimd_limit `,
		`riftplane_aimd_inflight 0`,
		`riftplane_aimd_rtt_gradient `,
	}
	for _, s := range want {
		if !strings.Contains(body, s) {
			t.Errorf("missing %q in /metrics:\n%s", s, body)
		}
	}
}

func TestIngestDocument_RecordsMetricsOnShed(t *testing.T) {
	limiter := aimd.NewLimiter()
	limiter.SetTenantCap("tenant-shed", 1)
	release, _, ok := limiter.Acquire("tenant-shed")
	if !ok {
		t.Fatal("expected initial acquire to succeed")
	}
	defer release(nil)

	metrics := telemetry.NewMetrics(prometheus.NewRegistry())
	srv := NewServer(limiter, &mockUploader{}, &mockStore{})
	srv.SetMetrics(metrics)
	client, cleanup := startTestServer(t, srv)
	defer cleanup()

	stream, err := client.IngestDocument(context.Background())
	if err != nil {
		t.Fatalf("IngestDocument: %v", err)
	}
	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Metadata{
			Metadata: &riftplanev1.DocumentMetadata{
				TenantId:       "tenant-shed",
				IdempotencyKey: "key-metrics-shed",
			},
		},
	}); err != nil {
		t.Fatalf("send metadata: %v", err)
	}
	_, err = stream.CloseAndRecv()
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted, got %v", err)
	}

	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()

	want := []string{
		`riftplane_aimd_shed_total{reason="limit",tenant="tenant-shed"} 1`,
		`riftplane_gateway_requests_total{code="ResourceExhausted",lane="none",tenant="tenant-shed"} 1`,
		`riftplane_gateway_request_duration_seconds_count 1`,
	}
	for _, s := range want {
		if !strings.Contains(body, s) {
			t.Errorf("missing %q in /metrics:\n%s", s, body)
		}
	}
}
