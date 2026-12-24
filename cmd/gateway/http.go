package main

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/storage"
	"github.com/r3yc0n1c/riftplane/internal/telemetry"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
)

type httpIngestResponse struct {
	DocID          string `json:"doc_id"`
	Status         string `json:"status"`
	Deduplicated   bool   `json:"deduplicated"`
	CanonicalDocID string `json:"canonical_doc_id"`
	AssignedLane   string `json:"assigned_lane"`
}

// NewHTTPHandler builds the HTTP/2 (h2c) + HTTP/1.1 handler exposing POST /v1/documents,
// GET /healthz, GET /readyz, and GET /metrics.
func NewHTTPHandler(srv *Server, metrics *telemetry.Metrics, readyCheck func(context.Context) error) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if readyCheck != nil {
			if err := readyCheck(r.Context()); err != nil {
				http.Error(w, "not ready: "+err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})

	if metrics != nil {
		srv.SetMetrics(metrics)
		mux.Handle("GET /metrics", metrics.Handler())
	}

	mux.HandleFunc("POST /v1/documents", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		// Cap multipart form parsing in memory; file bytes stream via MultipartReader.
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			http.Error(w, "invalid multipart form: "+err.Error(), http.StatusBadRequest)
			return
		}
		defer func() {
			if r.MultipartForm != nil {
				_ = r.MultipartForm.RemoveAll()
			}
		}()

		tenantID := strings.TrimSpace(r.FormValue("tenant_id"))
		idempotencyKey := strings.TrimSpace(r.FormValue("idempotency_key"))
		if tenantID == "" || idempotencyKey == "" {
			http.Error(w, "tenant_id and idempotency_key are required", http.StatusBadRequest)
			return
		}
		docType := parseDocType(r.FormValue("doc_type"))

		file, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, "file field is required: "+err.Error(), http.StatusBadRequest)
			return
		}
		defer func() { _ = file.Close() }()

		// 1. Acquire AIMD slot via the shared limiter.
		release, retryAfter, ok := srv.limiter.Acquire(tenantID)
		if !ok {
			srv.recordShed(tenantID, "limit", strconv.Itoa(http.StatusTooManyRequests), start)
			secs := max(1, int(math.Ceil(retryAfter.Seconds())))
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			http.Error(w, "server busy; retry after backoff", http.StatusTooManyRequests)
			return
		}
		var releaseErr error
		defer func() {
			release(releaseErr)
			srv.updateAIMDGauges()
		}()
		srv.updateAIMDGauges()

		ctx := r.Context()

		// 2. Tier-1 idempotency check via the shared store.
		rec, found, err := srv.store.CheckIdempotency(ctx, tenantID, idempotencyKey)
		if err != nil {
			releaseErr = err
			srv.recordRequest(tenantID, "none", strconv.Itoa(http.StatusInternalServerError), start)
			http.Error(w, "check idempotency: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if found {
			canonical := ""
			if rec.CanonicalDocID != nil {
				canonical = rec.CanonicalDocID.String()
			}
			srv.recordRequest(tenantID, "skipped", strconv.Itoa(http.StatusAccepted), start)
			writeJSON(w, http.StatusAccepted, httpIngestResponse{
				DocID:          rec.DocID.String(),
				Status:         rec.Status,
				Deduplicated:   true,
				CanonicalDocID: canonical,
				AssignedLane:   "skipped",
			})
			return
		}

		// 3. Stream PDF bytes through the shared ClaimCheckUploader.
		docID := uuid.New()
		upCtx, upSpan := otel.Tracer("gateway").Start(ctx, "claimcheck.upload")
		upRes, err := srv.uploader.Upload(upCtx, tenantID, docID.String(), srv.now(), file)
		upSpan.End()
		if err != nil {
			if errors.Is(err, storage.ErrNotPDF) || errors.Is(err, storage.ErrPayloadTooLarge) {
				srv.recordRequest(tenantID, "none", strconv.Itoa(http.StatusBadRequest), start)
				http.Error(w, "invalid PDF upload: "+err.Error(), http.StatusBadRequest)
				return
			}
			releaseErr = err
			srv.recordRequest(tenantID, "none", strconv.Itoa(http.StatusInternalServerError), start)
			http.Error(w, "upload failed: "+err.Error(), http.StatusInternalServerError)
			return
		}

		// 4. Commit atomically through the shared outbox.Store.
		commitCtx, commitSpan := otel.Tracer("gateway").Start(ctx, "postgres.outbox_commit")
		res, err := srv.store.CommitIngestedDocument(commitCtx, outbox.IngestRequest{
			DocID:          docID,
			TenantID:       tenantID,
			IdempotencyKey: idempotencyKey,
			DocType:        docType,
			SHA256:         upRes.SHA256,
			S3URI:          upRes.S3URI,
			Lane:           upRes.Lane,
		})
		commitSpan.End()
		if err != nil {
			releaseErr = err
			srv.recordRequest(tenantID, "none", strconv.Itoa(http.StatusInternalServerError), start)
			http.Error(w, "commit document: "+err.Error(), http.StatusInternalServerError)
			return
		}

		canonical := ""
		if res.CanonicalDocID != nil {
			canonical = res.CanonicalDocID.String()
		}
		srv.recordRequest(tenantID, res.AssignedLane, strconv.Itoa(http.StatusAccepted), start)
		writeJSON(w, http.StatusAccepted, httpIngestResponse{
			DocID:          res.DocID.String(),
			Status:         res.Status,
			Deduplicated:   res.Deduplicated,
			CanonicalDocID: canonical,
			AssignedLane:   res.AssignedLane,
		})
	})

	return otelhttp.NewHandler(mux, "gateway.http")
}

func parseDocType(raw string) riftplanev1.DocType {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "GST_INVOICE", "DOC_TYPE_GST_INVOICE":
		return riftplanev1.DocType_DOC_TYPE_GST_INVOICE
	case "DISCOM_BILL", "DOC_TYPE_DISCOM_BILL":
		return riftplanev1.DocType_DOC_TYPE_DISCOM_BILL
	default:
		return riftplanev1.DocType_DOC_TYPE_AUTO
	}
}

func writeJSON(w http.ResponseWriter, statusCode int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(v)
}
