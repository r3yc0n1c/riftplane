package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/pressly/goose/v3"
	"github.com/prometheus/client_golang/prometheus"
	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
	"github.com/r3yc0n1c/riftplane/internal/aimd"
	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/storage"
	"github.com/r3yc0n1c/riftplane/internal/telemetry"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	tcminio "github.com/testcontainers/testcontainers-go/modules/minio"
	"github.com/testcontainers/testcontainers-go/wait"
)

const integrationBucket = "riftplane-raw"

func setupIntegrationDeps(t *testing.T) (*pgxpool.Pool, *minio.Client) {
	t.Helper()
	ctx := context.Background()

	pgContainer, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("riftplane"),
		postgres.WithUsername("riftplane"),
		postgres.WithPassword("riftplane"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}
	t.Cleanup(func() { _ = pgContainer.Terminate(context.Background()) })

	dsn, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("postgres dsn: %v", err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	db := stdlib.OpenDBFromPool(pool)
	t.Cleanup(func() { _ = db.Close() })
	if err := goose.SetDialect("postgres"); err != nil {
		t.Fatalf("goose dialect: %v", err)
	}
	if err := goose.Up(db, "../../migrations"); err != nil {
		t.Fatalf("goose up: %v", err)
	}

	mcContainer, err := tcminio.Run(ctx, "cgr.dev/chainguard/minio:latest")
	if err != nil {
		t.Fatalf("start minio container: %v", err)
	}
	t.Cleanup(func() { _ = mcContainer.Terminate(context.Background()) })

	endpoint, err := mcContainer.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("minio endpoint: %v", err)
	}
	mc, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(mcContainer.Username, mcContainer.Password, ""),
		Secure: false,
	})
	if err != nil {
		t.Fatalf("minio client: %v", err)
	}
	if err := mc.MakeBucket(ctx, integrationBucket, minio.MakeBucketOptions{}); err != nil {
		t.Fatalf("make bucket: %v", err)
	}
	return pool, mc
}

func TestIntegration_HTTPAndGRPC_EndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Testcontainers integration test in -short mode")
	}

	pool, mc := setupIntegrationDeps(t)
	ctx := context.Background()

	limiter := aimd.NewLimiter()
	uploader := storage.NewClaimCheckUploader(mc, integrationBucket)
	store := outbox.NewStore(pool)
	metrics := telemetry.NewMetrics(prometheus.NewRegistry())

	srv := NewServer(limiter, uploader, store)
	srv.SetMetrics(metrics)

	readyCheck := func(rctx context.Context) error {
		if err := pool.Ping(rctx); err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		exists, err := mc.BucketExists(rctx, integrationBucket)
		if err != nil {
			return fmt.Errorf("minio: %w", err)
		}
		if !exists {
			return fmt.Errorf("minio: bucket %s not found", integrationBucket)
		}
		return nil
	}

	httpHandler := NewHTTPHandler(srv, metrics, readyCheck)
	grpcClient, cleanup := startTestServer(t, srv)
	defer cleanup()

	// a) GET /readyz returns 200 OK against live Postgres + MinIO.
	rz := httptest.NewRecorder()
	httpHandler.ServeHTTP(rz, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rz.Code != http.StatusOK {
		t.Fatalf("readyz expected 200, got %d: %s", rz.Code, rz.Body.String())
	}

	// b1) HTTP POST /v1/documents persists blob in MinIO + rows in documents/outbox_events.
	pdfHTTP := []byte("%PDF-1.7\n1 0 obj\n<< /Type /Catalog /Font << /F1 2 0 R >> >>\nendobj\n%%EOF\n")
	hrec := httptest.NewRecorder()
	httpHandler.ServeHTTP(hrec, newMultipartUpload(t, "tenant-it-http", "it-key-http-1", "GST_INVOICE", pdfHTTP))
	if hrec.Code != http.StatusAccepted {
		t.Fatalf("HTTP upload expected 202, got %d: %s", hrec.Code, hrec.Body.String())
	}
	var hResp httpIngestResponse
	if err := json.Unmarshal(hrec.Body.Bytes(), &hResp); err != nil {
		t.Fatalf("unmarshal HTTP response: %v", err)
	}

	// b2) gRPC IngestDocument persists blob in MinIO + rows in documents/outbox_events.
	pdfGRPC := []byte("%PDF-1.7\n1 0 obj\n<< /Type /Catalog /ToUnicode 3 0 R >>\nendobj\n%%EOF\n")
	stream, err := grpcClient.IngestDocument(ctx)
	if err != nil {
		t.Fatalf("gRPC IngestDocument: %v", err)
	}
	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Metadata{
			Metadata: &riftplanev1.DocumentMetadata{
				TenantId:       "tenant-it-grpc",
				IdempotencyKey: "it-key-grpc-1",
				DocType:        riftplanev1.DocType_DOC_TYPE_DISCOM_BILL,
			},
		},
	}); err != nil {
		t.Fatalf("gRPC send metadata: %v", err)
	}
	if err := stream.Send(&riftplanev1.IngestDocumentRequest{
		Payload: &riftplanev1.IngestDocumentRequest_Chunk{Chunk: pdfGRPC},
	}); err != nil {
		t.Fatalf("gRPC send chunk: %v", err)
	}
	gResp, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("gRPC CloseAndRecv: %v", err)
	}

	for _, tc := range []struct {
		name  string
		docID string
	}{
		{"http", hResp.DocID},
		{"grpc", gResp.GetDocId()},
	} {
		var s3URI string
		if err := pool.QueryRow(ctx, `SELECT s3_uri FROM documents WHERE doc_id = $1`, tc.docID).Scan(&s3URI); err != nil {
			t.Fatalf("%s: query documents for %s: %v", tc.name, tc.docID, err)
		}
		var outboxCount int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE doc_id = $1`, tc.docID).Scan(&outboxCount); err != nil {
			t.Fatalf("%s: query outbox_events for %s: %v", tc.name, tc.docID, err)
		}
		if outboxCount != 1 {
			t.Fatalf("%s: expected 1 outbox_events row, got %d", tc.name, outboxCount)
		}
		objKey := strings.TrimPrefix(s3URI, "s3://"+integrationBucket+"/")
		if _, err := mc.StatObject(ctx, integrationBucket, objKey, minio.StatObjectOptions{}); err != nil {
			t.Fatalf("%s: MinIO StatObject(%s): %v", tc.name, objKey, err)
		}
	}

	// Verify /metrics exposes non-zero samples from both transports.
	mrec := httptest.NewRecorder()
	httpHandler.ServeHTTP(mrec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := mrec.Body.String()
	for _, line := range []string{
		`riftplane_gateway_requests_total{code="202",lane="fast",tenant="tenant-it-http"} 1`,
		`riftplane_gateway_requests_total{code="OK",lane="fast",tenant="tenant-it-grpc"} 1`,
		`riftplane_gateway_request_duration_seconds_count 2`,
		`riftplane_aimd_limit `,
		`riftplane_aimd_inflight 0`,
		`riftplane_aimd_rtt_gradient `,
	} {
		if !strings.Contains(body, line) {
			t.Errorf("missing %q in /metrics:\n%s", line, body)
		}
	}
}
