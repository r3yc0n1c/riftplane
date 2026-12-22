package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/r3yc0n1c/riftplane/internal/aimd"
	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/storage"
	"github.com/r3yc0n1c/riftplane/internal/telemetry"
)

func newMultipartUpload(t *testing.T, tenantID, idempotencyKey, docType string, body []byte) *http.Request {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("tenant_id", tenantID)
	_ = mw.WriteField("idempotency_key", idempotencyKey)
	if docType != "" {
		_ = mw.WriteField("doc_type", docType)
	}
	fw, err := mw.CreateFormFile("file", "invoice.pdf")
	if err != nil {
		t.Fatalf("create form file: %v", err)
	}
	if _, err := fw.Write(body); err != nil {
		t.Fatalf("write form file: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/documents", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	return req
}

func TestHTTP_UploadAccepted(t *testing.T) {
	docID := uuid.New()
	uploader := &mockUploader{
		fn: func(_ context.Context, tenantID, id string, _ time.Time, r io.Reader) (storage.UploadResult, error) {
			h := sha256.New()
			n, err := io.Copy(h, r)
			if err != nil {
				return storage.UploadResult{}, err
			}
			return storage.UploadResult{
				S3URI:     "s3://riftplane-raw/" + tenantID + "/2026-12/" + id + ".pdf",
				SHA256:    hex.EncodeToString(h.Sum(nil)),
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
			return outbox.IngestResult{
				DocID:        docID,
				Status:       "INGESTED",
				Deduplicated: false,
				AssignedLane: "fast",
			}, nil
		},
	}

	metrics := telemetry.NewMetrics(prometheus.NewRegistry())
	srv := NewServer(aimd.NewLimiter(), uploader, store)
	h := NewHTTPHandler(srv, metrics, func(context.Context) error { return nil })

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, newMultipartUpload(t, "tenant-a", "key-1", "GST_INVOICE", []byte("%PDF-1.7 test")))

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp httpIngestResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp.DocID != docID.String() || resp.Status != "INGESTED" || resp.Deduplicated || resp.AssignedLane != "fast" {
		t.Fatalf("unexpected response payload: %+v", resp)
	}
}

func TestHTTP_SaturatedAIMDReturns429(t *testing.T) {
	limiter := aimd.NewLimiter()
	limiter.SetTenantCap("tenant-busy", 1)
	release, _, ok := limiter.Acquire("tenant-busy")
	if !ok {
		t.Fatal("expected initial acquire to succeed")
	}
	defer release(nil)

	metrics := telemetry.NewMetrics(prometheus.NewRegistry())
	srv := NewServer(limiter, &mockUploader{}, &mockStore{})
	h := NewHTTPHandler(srv, metrics, func(context.Context) error { return nil })

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, newMultipartUpload(t, "tenant-busy", "key-2", "AUTO", []byte("%PDF-1.7")))

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("expected non-empty Retry-After header")
	}

	mrec := httptest.NewRecorder()
	h.ServeHTTP(mrec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(mrec.Body.String(), `riftplane_aimd_shed_total{reason="limit",tenant="tenant-busy"} 1`) {
		t.Fatalf("expected shed metric incremented in:\n%s", mrec.Body.String())
	}
}

func TestHTTP_MetricsExposeAllFamilies(t *testing.T) {
	uploader := &mockUploader{
		fn: func(_ context.Context, tenantID, id string, _ time.Time, r io.Reader) (storage.UploadResult, error) {
			n, _ := io.Copy(io.Discard, r)
			return storage.UploadResult{
				S3URI:     "s3://riftplane-raw/" + tenantID + "/2026-12/" + id + ".pdf",
				SHA256:    strings.Repeat("a", 64),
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
	limiter := aimd.NewLimiter()
	metrics := telemetry.NewMetrics(prometheus.NewRegistry())
	srv := NewServer(limiter, uploader, store)
	h := NewHTTPHandler(srv, metrics, func(context.Context) error { return nil })

	// 1 successful upload (populates request counter, duration, AIMD limit/gradient).
	h.ServeHTTP(httptest.NewRecorder(), newMultipartUpload(t, "t1", "k1", "GST_INVOICE", []byte("%PDF-1.7")))

	// 1 shed request (populates shed counter).
	limiter.SetTenantCap("t2", 1)
	rel, _, _ := limiter.Acquire("t2")
	defer rel(nil)
	h.ServeHTTP(httptest.NewRecorder(), newMultipartUpload(t, "t2", "k2", "AUTO", []byte("%PDF-1.7")))

	mrec := httptest.NewRecorder()
	h.ServeHTTP(mrec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := mrec.Body.String()

	families := []string{
		"riftplane_gateway_requests_total",
		"riftplane_gateway_request_duration_seconds",
		"riftplane_aimd_limit",
		"riftplane_aimd_inflight",
		"riftplane_aimd_rtt_gradient",
		"riftplane_aimd_shed_total",
	}
	for _, f := range families {
		if !strings.Contains(body, f) {
			t.Errorf("missing metric family %s in /metrics output", f)
		}
	}
	if !strings.Contains(body, `riftplane_gateway_requests_total{code="202",lane="fast",tenant="t1"} 1`) {
		t.Errorf("expected 202 request counter in:\n%s", body)
	}
	if !strings.Contains(body, `riftplane_aimd_shed_total{reason="limit",tenant="t2"} 1`) {
		t.Errorf("expected shed counter in:\n%s", body)
	}
}

func TestHTTP_HealthzAndReadyz(t *testing.T) {
	srv := NewServer(aimd.NewLimiter(), &mockUploader{}, &mockStore{})
	metrics := telemetry.NewMetrics(prometheus.NewRegistry())

	hOK := NewHTTPHandler(srv, metrics, func(context.Context) error { return nil })
	hz := httptest.NewRecorder()
	hOK.ServeHTTP(hz, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if hz.Code != http.StatusOK {
		t.Fatalf("healthz expected 200, got %d", hz.Code)
	}
	rz := httptest.NewRecorder()
	hOK.ServeHTTP(rz, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rz.Code != http.StatusOK {
		t.Fatalf("readyz expected 200, got %d", rz.Code)
	}

	hFail := NewHTTPHandler(srv, metrics, func(context.Context) error { return errors.New("postgres down") })
	rzFail := httptest.NewRecorder()
	hFail.ServeHTTP(rzFail, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rzFail.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz expected 503 when dep fails, got %d", rzFail.Code)
	}
}
