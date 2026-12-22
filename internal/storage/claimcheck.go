package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/minio/minio-go/v7"
)

const (
	// MaxPayloadBytes is the hard 25 MiB cap on incoming PDF streams.
	MaxPayloadBytes = 25 << 20
	inspectBufCap   = 128 << 10
	magicScanLimit  = 1 << 10
)

// Lane represents the routing classification of an ingested PDF.
type Lane string

const (
	LaneFast            Lane = "FAST"
	LaneOCR             Lane = "OCR"
	LanePoisonEncrypted Lane = "POISON_ENCRYPTED"
)

var (
	// ErrNotPDF indicates the stream does not begin with a %PDF- header within the first 1 KiB.
	ErrNotPDF = errors.New("payload is not a PDF")
	// ErrPayloadTooLarge indicates the stream exceeded MaxPayloadBytes.
	ErrPayloadTooLarge = errors.New("payload exceeds 25 MiB limit")
)

// UploadResult holds the metadata and classification produced by ClaimCheckUploader.
type UploadResult struct {
	S3URI     string
	SHA256    string
	SizeBytes int64
	Lane      Lane
}

// ClaimCheckUploader streams PDF bytes to MinIO while computing SHA-256 and classifying the PDF.
type ClaimCheckUploader struct {
	client *minio.Client
	bucket string
}

// NewClaimCheckUploader returns a ClaimCheckUploader targeting the given MinIO client and bucket.
func NewClaimCheckUploader(client *minio.Client, bucket string) *ClaimCheckUploader {
	return &ClaimCheckUploader{
		client: client,
		bucket: bucket,
	}
}

type boundedBuffer struct {
	buf []byte
	cap int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if rem := b.cap - len(b.buf); rem > 0 {
		if len(p) <= rem {
			b.buf = append(b.buf, p...)
		} else {
			b.buf = append(b.buf, p[:rem]...)
		}
	}
	return len(p), nil
}

type limitFailReader struct {
	r   io.Reader
	rem int64
}

func (l *limitFailReader) Read(p []byte) (int, error) {
	if l.rem <= 0 {
		var probe [1]byte
		n, err := l.r.Read(probe[:])
		if n > 0 {
			return 0, ErrPayloadTooLarge
		}
		if err != nil {
			return 0, err
		}
		return 0, ErrPayloadTooLarge
	}
	if int64(len(p)) > l.rem {
		p = p[:l.rem]
	}
	n, err := l.r.Read(p)
	l.rem -= int64(n)
	return n, err
}

// Upload streams r to MinIO at s3://{bucket}/{tenant_id}/{yyyy-mm}/{doc_id}.pdf,
// computing its SHA-256, enforcing MaxPayloadBytes, and classifying its PDF lane.
func (u *ClaimCheckUploader) Upload(ctx context.Context, tenantID, docID string, now time.Time, r io.Reader) (UploadResult, error) {
	var magicBuf [magicScanLimit]byte
	n, err := io.ReadFull(r, magicBuf[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return UploadResult{}, fmt.Errorf("read header: %w", err)
	}
	head := magicBuf[:n]
	if !bytes.Contains(head, []byte("%PDF-")) {
		return UploadResult{}, ErrNotPDF
	}

	key := fmt.Sprintf("%s/%s/%s.pdf", tenantID, now.UTC().Format("2006-01"), docID)

	hasher := sha256.New()
	inspector := &boundedBuffer{buf: make([]byte, 0, inspectBufCap), cap: inspectBufCap}
	stream := io.MultiReader(bytes.NewReader(head), r)
	tee := io.TeeReader(&limitFailReader{r: stream, rem: MaxPayloadBytes}, io.MultiWriter(hasher, inspector))

	info, err := u.client.PutObject(ctx, u.bucket, key, tee, -1, minio.PutObjectOptions{
		ContentType: "application/pdf",
		PartSize:    5 * 1024 * 1024, // S3 minimum; default 16 MiB OOMKills 256 MiB gateway under burst
		NumThreads:  1,
	})
	if err != nil {
		if errors.Is(err, ErrPayloadTooLarge) {
			return UploadResult{}, ErrPayloadTooLarge
		}
		return UploadResult{}, fmt.Errorf("put object %s: %w", key, err)
	}

	lane, err := classifyPDF(inspector.buf)
	if err != nil {
		return UploadResult{}, err
	}

	return UploadResult{
		S3URI:     fmt.Sprintf("s3://%s/%s", u.bucket, key),
		SHA256:    hex.EncodeToString(hasher.Sum(nil)),
		SizeBytes: info.Size,
		Lane:      lane,
	}, nil
}

func classifyPDF(head []byte) (Lane, error) {
	magicWindow := head
	if len(magicWindow) > magicScanLimit {
		magicWindow = magicWindow[:magicScanLimit]
	}
	if !bytes.Contains(magicWindow, []byte("%PDF-")) {
		return "", ErrNotPDF
	}
	if bytes.Contains(head, []byte("/Encrypt")) {
		return LanePoisonEncrypted, nil
	}
	if bytes.Contains(head, []byte("/Font")) || bytes.Contains(head, []byte("/ToUnicode")) {
		return LaneFast, nil
	}
	return LaneOCR, nil
}
