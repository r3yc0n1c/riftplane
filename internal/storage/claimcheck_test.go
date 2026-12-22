package storage_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	tcminio "github.com/testcontainers/testcontainers-go/modules/minio"

	"github.com/r3yc0n1c/riftplane/internal/storage"
)

const testBucket = "riftplane-raw"

func setupMinIO(tb testing.TB) *minio.Client {
	tb.Helper()
	ctx := context.Background()

	container, err := tcminio.Run(ctx, "cgr.dev/chainguard/minio:latest")
	if err != nil {
		tb.Fatalf("start minio container: %v", err)
	}
	tb.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			tb.Logf("terminate minio container: %v", err)
		}
	})

	connStr, err := container.ConnectionString(ctx)
	if err != nil {
		tb.Fatalf("minio connection string: %v", err)
	}

	client, err := minio.New(connStr, &minio.Options{
		Creds:  credentials.NewStaticV4(container.Username, container.Password, ""),
		Secure: false,
	})
	if err != nil {
		tb.Fatalf("create minio client: %v", err)
	}

	if err := client.MakeBucket(ctx, testBucket, minio.MakeBucketOptions{}); err != nil {
		tb.Fatalf("make bucket: %v", err)
	}
	return client
}

func TestUpload_DigitalPDF(t *testing.T) {
	client := setupMinIO(t)
	uploader := storage.NewClaimCheckUploader(client, testBucket)

	payload := []byte("%PDF-1.7\n1 0 obj\n<< /Type /Catalog /Font << /F1 2 0 R >> >>\nendobj\n%%EOF\n")
	sum := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(sum[:])

	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	res, err := uploader.Upload(context.Background(), "tenant-a", "doc-001", now, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}

	wantURI := "s3://riftplane-raw/tenant-a/2026-12/doc-001.pdf"
	if res.S3URI != wantURI {
		t.Errorf("S3URI = %q, want %q", res.S3URI, wantURI)
	}
	if res.SHA256 != wantSHA {
		t.Errorf("SHA256 = %q, want %q", res.SHA256, wantSHA)
	}
	if res.SizeBytes != int64(len(payload)) {
		t.Errorf("SizeBytes = %d, want %d", res.SizeBytes, len(payload))
	}
	if res.Lane != storage.LaneFast {
		t.Errorf("Lane = %q, want %q", res.Lane, storage.LaneFast)
	}

	obj, err := client.GetObject(context.Background(), testBucket, "tenant-a/2026-12/doc-001.pdf", minio.GetObjectOptions{})
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	defer func() { _ = obj.Close() }()

	gotBytes, err := io.ReadAll(obj)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Errorf("stored bytes mismatch: got %d bytes, want %d bytes", len(gotBytes), len(payload))
	}
}

func TestUpload_ScannedPDF(t *testing.T) {
	client := setupMinIO(t)
	uploader := storage.NewClaimCheckUploader(client, testBucket)

	payload := []byte("%PDF-1.7\n1 0 obj\n<< /Type /XObject /Subtype /Image >>\nendobj\n%%EOF\n")
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	res, err := uploader.Upload(context.Background(), "tenant-a", "doc-002", now, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if res.Lane != storage.LaneOCR {
		t.Errorf("Lane = %q, want %q", res.Lane, storage.LaneOCR)
	}
}

func TestUpload_EncryptedPDF(t *testing.T) {
	client := setupMinIO(t)
	uploader := storage.NewClaimCheckUploader(client, testBucket)

	payload := []byte("%PDF-1.7\n1 0 obj\n<< /Filter /Standard /Encrypt 2 0 R /Font << /F1 3 0 R >> >>\nendobj\n%%EOF\n")
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	res, err := uploader.Upload(context.Background(), "tenant-a", "doc-003", now, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if res.Lane != storage.LanePoisonEncrypted {
		t.Errorf("Lane = %q, want %q", res.Lane, storage.LanePoisonEncrypted)
	}

	// Raw blob must still be persisted for DLQ audit.
	stat, err := client.StatObject(context.Background(), testBucket, "tenant-a/2026-12/doc-003.pdf", minio.StatObjectOptions{})
	if err != nil {
		t.Fatalf("StatObject failed (expected persisted blob): %v", err)
	}
	if stat.Size != int64(len(payload)) {
		t.Errorf("StatObject Size = %d, want %d", stat.Size, len(payload))
	}
}

func TestUpload_OversizeStream(t *testing.T) {
	client := setupMinIO(t)
	uploader := storage.NewClaimCheckUploader(client, testBucket)

	header := []byte("%PDF-1.7\n/Font\n")
	oversize := io.MultiReader(
		bytes.NewReader(header),
		io.LimitReader(zeroReader{}, int64(storage.MaxPayloadBytes-len(header)+1)),
	)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	_, err := uploader.Upload(context.Background(), "tenant-a", "doc-004", now, oversize)
	if !errors.Is(err, storage.ErrPayloadTooLarge) {
		t.Fatalf("Upload err = %v, want ErrPayloadTooLarge", err)
	}

	_, err = client.StatObject(context.Background(), testBucket, "tenant-a/2026-12/doc-004.pdf", minio.StatObjectOptions{})
	if err == nil {
		t.Fatalf("expected no object in MinIO after ErrPayloadTooLarge, but StatObject succeeded")
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestUpload_NonPDF(t *testing.T) {
	client := setupMinIO(t)
	uploader := storage.NewClaimCheckUploader(client, testBucket)

	cases := []struct {
		name    string
		payload []byte
	}{
		{"png", []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR")},
		{"shell_script", []byte("#!/bin/sh\necho hello\n")},
	}

	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			docID := "doc-nonpdf-" + tc.name
			_, err := uploader.Upload(context.Background(), "tenant-a", docID, now, bytes.NewReader(tc.payload))
			if !errors.Is(err, storage.ErrNotPDF) {
				t.Fatalf("Upload err = %v, want ErrNotPDF", err)
			}

			key := "tenant-a/2026-12/" + docID + ".pdf"
			_, err = client.StatObject(context.Background(), testBucket, key, minio.StatObjectOptions{})
			if err == nil {
				t.Fatalf("expected no object in MinIO after ErrNotPDF, but StatObject succeeded")
			}
		})
	}
}

func BenchmarkUpload_20MiB(b *testing.B) {
	client := setupMinIO(b)
	uploader := storage.NewClaimCheckUploader(client, testBucket)

	const size20MiB = 20 << 20
	header := []byte("%PDF-1.7\n/Font\n")
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stream := io.MultiReader(
			bytes.NewReader(header),
			io.LimitReader(zeroReader{}, int64(size20MiB-len(header))),
		)
		docID := fmt.Sprintf("bench-%d", i)
		if _, err := uploader.Upload(context.Background(), "tenant-bench", docID, now, stream); err != nil {
			b.Fatalf("Upload failed: %v", err)
		}
	}
}
