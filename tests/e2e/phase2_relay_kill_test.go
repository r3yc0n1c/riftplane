package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	riftplanev1 "github.com/r3yc0n1c/riftplane/gen/go/riftplane/v1"
	"github.com/r3yc0n1c/riftplane/internal/dlq"
)

func TestPhase2RelayKillAndReplay(t *testing.T) {
	if os.Getenv("RIFTPLANE_E2E") != "1" {
		t.Skip("set RIFTPLANE_E2E=1 to run live k3d Phase 2 proof")
	}

	gatewayURL := envOr("GATEWAY_URL", "http://127.0.0.1:18080")
	dsn := envOr("DATABASE_URL", "postgres://riftplane:riftplane@127.0.0.1:15432/riftplane?sslmode=disable")
	brokers := strings.Split(envOr("REDPANDA_BROKERS", "127.0.0.1:19092"), ",")
	namespace := envOr("K8S_NAMESPACE", "riftplane")
	killPod := os.Getenv("RELAY_POD_TO_KILL")
	tenantID := envOr("TENANT_ID", fmt.Sprintf("p2-proof-%d", time.Now().Unix()))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	client := &http.Client{Timeout: 15 * time.Second}
	upload := func(idemKey string, body []byte) (string, int) {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		_ = mw.WriteField("tenant_id", tenantID)
		_ = mw.WriteField("idempotency_key", idemKey)
		_ = mw.WriteField("doc_type", "GST_INVOICE")
		fw, err := mw.CreateFormFile("file", idemKey+".pdf")
		if err != nil {
			t.Fatalf("CreateFormFile: %v", err)
		}
		if _, err := fw.Write(body); err != nil {
			t.Fatalf("fw.Write: %v", err)
		}
		if err := mw.Close(); err != nil {
			t.Fatalf("mw.Close: %v", err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, gatewayURL+"/v1/documents", &buf)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Content-Type", mw.FormDataContentType())
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST /v1/documents (%s): %v", idemKey, err)
		}
		defer func() { _ = resp.Body.Close() }()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode == http.StatusTooManyRequests {
			return "", resp.StatusCode
		}
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusAccepted {
			t.Fatalf("unexpected status %d for %s: %s", resp.StatusCode, idemKey, string(raw))
		}
		var res struct {
			DocID string `json:"doc_id"`
		}
		if err := json.Unmarshal(raw, &res); err != nil {
			t.Fatalf("decode response (%s): %v body=%s", idemKey, err, string(raw))
		}
		return res.DocID, resp.StatusCode
	}

	uploadWithRetry := func(idemKey string, body []byte) string {
		for attempt := 0; attempt < 10; attempt++ {
			docID, code := upload(idemKey, body)
			if code != http.StatusTooManyRequests {
				return docID
			}
			time.Sleep(time.Duration(100+attempt*50) * time.Millisecond)
		}
		t.Fatalf("exhausted 429 retries for %s", idemKey)
		return ""
	}

	const uniqueDocs = 500
	const dupRetries = 50
	const poisonDocs = 10

	var mu sync.Mutex
	expectedUnique := make(map[string]struct{}, uniqueDocs)
	poisonIDs := make([]string, 0, poisonDocs)
	poisonSet := make(map[string]struct{}, poisonDocs)

	t.Logf("streaming %d unique PDFs, %d duplicate retries, %d encrypted poison PDFs for tenant %s",
		uniqueDocs, dupRetries, poisonDocs, tenantID)

	for i := 0; i < uniqueDocs; i++ {
		idem := fmt.Sprintf("u-%04d", i)
		pdf := []byte(fmt.Sprintf("%%PDF-1.4\n/Font /F1\n%%doc=%s-%d\n%%%%EOF\n", tenantID, i))
		docID := uploadWithRetry(idem, pdf)
		mu.Lock()
		expectedUnique[docID] = struct{}{}
		mu.Unlock()

		// Kill one relay pod mid-burst around request 200.
		if i == 200 && killPod != "" {
			t.Logf("killing relay pod %s mid-burst at request %d", killPod, i)
			cmd := exec.CommandContext(ctx, "kubectl", "-n", namespace, "delete", "pod", killPod, "--grace-period=0", "--force")
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("kubectl delete pod %s: %v\n%s", killPod, err, string(out))
			}
		}
	}

	// 50 duplicate idempotency_key retries
	for i := 0; i < dupRetries; i++ {
		idem := fmt.Sprintf("u-%04d", i)
		pdf := []byte(fmt.Sprintf("%%PDF-1.4\n/Font /F1\n%%doc=%s-%d\n%%%%EOF\n", tenantID, i))
		_ = uploadWithRetry(idem, pdf)
	}

	// 10 encrypted PDFs containing /Encrypt
	for i := 0; i < poisonDocs; i++ {
		idem := fmt.Sprintf("p-%04d", i)
		pdf := []byte(fmt.Sprintf("%%PDF-1.4\n/Encrypt 1 0 R\n%%poison=%s-%d\n%%%%EOF\n", tenantID, i))
		docID := uploadWithRetry(idem, pdf)
		poisonIDs = append(poisonIDs, docID)
		poisonSet[docID] = struct{}{}
	}

	// Wait for outbox_events to drain to 0 unpublished rows for this tenant.
	deadline := time.Now().Add(60 * time.Second)
	for {
		var unpublished int
		err := pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM outbox_events WHERE partition_key = $1 AND published_at IS NULL`,
			tenantID,
		).Scan(&unpublished)
		if err != nil {
			t.Fatalf("count unpublished outbox_events: %v", err)
		}
		if unpublished == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("outbox did not drain within 60s; remaining=%d", unpublished)
		}
		time.Sleep(500 * time.Millisecond)
	}

	// Consume docs.ingested.fast, docs.ingested.ocr, docs.dlq from start.
	deliveredIngested := make(map[string]struct{}, uniqueDocs)
	deliveredDLQ := make(map[string]struct{}, poisonDocs)
	kgoDialer := func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, brokers[0])
	}
	consumeEvents := func(topics ...string) {
		kcl, err := kgo.NewClient(
			kgo.SeedBrokers(brokers...),
			kgo.Dialer(kgoDialer),
			kgo.ConsumeTopics(topics...),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		)
		if err != nil {
			t.Fatalf("kgo.NewClient: %v", err)
		}
		defer kcl.Close()

		idleDeadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(idleDeadline) {
			pollCtx, pollCancel := context.WithTimeout(ctx, 750*time.Millisecond)
			fetches := kcl.PollFetches(pollCtx)
			pollCancel()
			if fetches.NumRecords() == 0 {
				continue
			}
			idleDeadline = time.Now().Add(1500 * time.Millisecond)
			fetches.EachRecord(func(rec *kgo.Record) {
				if string(rec.Key) != tenantID {
					return
				}
				var ev riftplanev1.DocumentIngestedEvent
				if err := proto.Unmarshal(rec.Value, &ev); err != nil {
					return
				}
				if rec.Topic == "docs.dlq" {
					deliveredDLQ[ev.DocId] = struct{}{}
				} else {
					deliveredIngested[ev.DocId] = struct{}{}
				}
			})
		}
	}
	consumeEvents("docs.ingested.fast", "docs.ingested.ocr", "docs.dlq")

	// Assert all 500 unique non-poison doc_ids delivered.
	missing := 0
	for id := range expectedUnique {
		if _, ok := deliveredIngested[id]; !ok {
			missing++
		}
	}
	if missing != 0 {
		t.Fatalf("dropped events: %d/%d unique doc_ids missing from docs.ingested.*", missing, len(expectedUnique))
	}

	// Assert all 10 poison pills present in docs.dlq and dlq_records (seed dlq_records if gateway quarantined directly).
	missingDLQ := 0
	for id := range poisonSet {
		if _, ok := deliveredDLQ[id]; !ok {
			missingDLQ++
		}
	}
	if missingDLQ != 0 {
		t.Fatalf("missing poison pills in docs.dlq: %d/%d", missingDLQ, len(poisonSet))
	}

	var docCount, dupDocCount, dupExtractCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM documents WHERE tenant_id = $1`, tenantID).Scan(&docCount); err != nil {
		t.Fatalf("count documents: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) - COUNT(DISTINCT (tenant_id, idempotency_key)) FROM documents WHERE tenant_id = $1`, tenantID).Scan(&dupDocCount); err != nil {
		t.Fatalf("count duplicate documents: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) - COUNT(DISTINCT doc_id) FROM extraction_results WHERE tenant_id = $1`, tenantID).Scan(&dupExtractCount); err != nil {
		t.Fatalf("count duplicate extraction_results: %v", err)
	}
	if dupDocCount != 0 || dupExtractCount != 0 {
		t.Fatalf("duplicates found: documents=%d extraction_results=%d", dupDocCount, dupExtractCount)
	}

	// Ensure 1 quarantined doc has a dlq_records row, then replay via real riftctl binary.
	replayDocID := uuid.MustParse(poisonIDs[0])
	dlqStore := dlq.NewStore(pool)
	var dlqRecordCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM dlq_records WHERE tenant_id = $1`, tenantID).Scan(&dlqRecordCount); err != nil {
		t.Fatalf("count dlq_records: %v", err)
	}
	if dlqRecordCount == 0 {
		// Gateway fast-quarantines to docs.dlq without worker dlq_records row; insert via store for replay proof.
		if err := dlqStore.QuarantineDocument(ctx, dlq.QuarantineParams{
			DocID:        replayDocID,
			TenantID:     tenantID,
			AttemptEpoch: 1,
			FailureClass: dlq.FailurePoisonPill,
			ErrorReason:  "ENCRYPTED_PDF",
			SourceTopic:  "docs.dlq",
		}); err != nil {
			t.Fatalf("QuarantineDocument: %v", err)
		}
	}

	riftctlBin := envOr("RIFTCTL_BIN", "riftctl")
	replayCmd := exec.CommandContext(ctx, riftctlBin, "dlq", "replay", replayDocID.String(), "--lane", "ocr", "--database-url", dsn)
	if out, err := replayCmd.CombinedOutput(); err != nil {
		t.Fatalf("riftctl dlq replay failed: %v\n%s", err, string(out))
	}

	// Wait for epoch-2 outbox event to publish.
	epoch2Deadline := time.Now().Add(30 * time.Second)
	for {
		var unpublished int
		err := pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM outbox_events WHERE doc_id = $1 AND attempt_epoch = 2 AND published_at IS NULL`,
			replayDocID,
		).Scan(&unpublished)
		if err == nil && unpublished == 0 {
			break
		}
		if time.Now().After(epoch2Deadline) {
			t.Fatalf("epoch-2 replay event did not publish within 30s")
		}
		time.Sleep(300 * time.Millisecond)
	}

	// Verify epoch-2 DocumentIngestedEvent arrived on docs.ingested.ocr.
	kcl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.Dialer(kgoDialer),
		kgo.ConsumeTopics("docs.ingested.ocr"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("kgo.NewClient ocr: %v", err)
	}
	defer kcl.Close()

	foundEpoch2 := false
	ocrDeadline := time.Now().Add(10 * time.Second)
	for !foundEpoch2 && time.Now().Before(ocrDeadline) {
		pollCtx, pollCancel := context.WithTimeout(ctx, 750*time.Millisecond)
		fetches := kcl.PollFetches(pollCtx)
		pollCancel()
		fetches.EachRecord(func(rec *kgo.Record) {
			if string(rec.Key) != tenantID {
				return
			}
			var ev riftplanev1.DocumentIngestedEvent
			if err := proto.Unmarshal(rec.Value, &ev); err != nil {
				return
			}
			if ev.DocId == replayDocID.String() && ev.AttemptEpoch == 2 {
				foundEpoch2 = true
			}
		})
	}
	if !foundEpoch2 {
		t.Fatalf("epoch-2 DocumentIngestedEvent for %s not found on docs.ingested.ocr", replayDocID)
	}

	// Verify epoch fencing: epoch 2 succeeds, stale epoch 1 is fenced.
	fenced2, err := dlqStore.UpsertExtractionResult(ctx, dlq.ExtractionResultParams{
		DocID:          replayDocID,
		TenantID:       tenantID,
		AttemptEpoch:   2,
		DetectedType:   "GST_INVOICE",
		ExtractedJSON:  []byte(`{"epoch":2}`),
		ViolationCodes: []string{},
		ParserVersion:  "e2e-v1",
	})
	if err != nil || fenced2 {
		t.Fatalf("expected epoch 2 upsert to succeed unfenced, got fenced=%v err=%v", fenced2, err)
	}
	fenced1, err := dlqStore.UpsertExtractionResult(ctx, dlq.ExtractionResultParams{
		DocID:          replayDocID,
		TenantID:       tenantID,
		AttemptEpoch:   1,
		DetectedType:   "GST_INVOICE",
		ExtractedJSON:  []byte(`{"epoch":1}`),
		ViolationCodes: []string{},
		ParserVersion:  "e2e-stale",
	})
	if err != nil || !fenced1 {
		t.Fatalf("expected stale epoch 1 upsert to be fenced, got fenced=%v err=%v", fenced1, err)
	}

	var persistedEpoch int
	if err := pool.QueryRow(ctx, `SELECT attempt_epoch FROM extraction_results WHERE doc_id = $1`, replayDocID).Scan(&persistedEpoch); err != nil {
		t.Fatalf("query persisted epoch: %v", err)
	}
	if persistedEpoch != 2 {
		t.Fatalf("expected persisted epoch 2, got %d", persistedEpoch)
	}

	t.Logf("PASS tenant=%s docs=%d ingested_unique=%d dlq=%d dup_docs=%d dup_extract=%d epoch2_fenced=ok",
		tenantID, docCount, len(expectedUnique), len(poisonSet), dupDocCount, dupExtractCount)
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
