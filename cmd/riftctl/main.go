package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"text/tabwriter"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/r3yc0n1c/riftplane/internal/dlq"
)

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	root := flag.NewFlagSet("riftctl", flag.ContinueOnError)
	root.SetOutput(stderr)
	dbURL := root.String("database-url", os.Getenv("DATABASE_URL"), "Postgres connection string")
	if err := root.Parse(args); err != nil {
		return 2
	}

	rest := root.Args()
	if len(rest) == 0 || rest[0] != "dlq" {
		_, _ = fmt.Fprintln(stderr, "usage: riftctl [--database-url URL] dlq <list|inspect|replay> [flags]")
		return 2
	}
	if len(rest) < 2 {
		_, _ = fmt.Fprintln(stderr, "usage: riftctl dlq <list|inspect|replay> [flags]")
		return 2
	}

	sub := rest[1]
	subArgs := rest[2:]

	switch sub {
	case "list":
		return runDLQList(ctx, *dbURL, subArgs, stdout, stderr)
	case "inspect":
		return runDLQInspect(ctx, *dbURL, subArgs, stdout, stderr)
	case "replay":
		return runDLQReplay(ctx, *dbURL, subArgs, stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "unknown dlq subcommand %q\n", sub)
		return 2
	}
}

func openStore(ctx context.Context, dbURL string) (*dlq.Store, func(), error) {
	if dbURL == "" {
		return nil, nil, errors.New("missing --database-url or DATABASE_URL")
	}
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return nil, nil, fmt.Errorf("connect database: %w", err)
	}
	return dlq.NewStore(pool), pool.Close, nil
}

func runDLQList(ctx context.Context, defaultDBURL string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("dlq list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dbURL := fs.String("database-url", defaultDBURL, "Postgres connection string")
	tenant := fs.String("tenant", "", "Filter by tenant ID")
	failureClass := fs.String("failure-class", "", "Filter by failure class (POISON_PILL|TRANSIENT_EXHAUSTED)")
	pendingOnly := fs.Bool("pending-only", false, "Only show un-replayed DLQ records")
	limit := fs.Int("limit", 50, "Maximum rows to return")
	asJSON := fs.Bool("json", false, "Emit JSON output")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if *failureClass != "" && *failureClass != dlq.FailurePoisonPill && *failureClass != dlq.FailureTransientExhausted {
		_, _ = fmt.Fprintf(stderr, "invalid --failure-class %q (want %s or %s)\n", *failureClass, dlq.FailurePoisonPill, dlq.FailureTransientExhausted)
		return 2
	}

	store, closeDB, err := openStore(ctx, *dbURL)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	defer closeDB()

	records, err := store.ListDLQ(ctx, dlq.DLQFilter{
		TenantID:     *tenant,
		FailureClass: *failureClass,
		PendingOnly:  *pendingOnly,
		Limit:        *limit,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "list dlq: %v\n", err)
		return 1
	}

	if *asJSON {
		if records == nil {
			records = []dlq.DLQRecord{}
		}
		if err := json.NewEncoder(stdout).Encode(records); err != nil {
			_, _ = fmt.Fprintf(stderr, "encode json: %v\n", err)
			return 1
		}
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ID\tDOC_ID\tTENANT\tEPOCH\tCLASS\tREPLAYED\tERROR")
	for _, r := range records {
		replayed := "no"
		if r.ReplayedAt != nil {
			replayed = r.ReplayedAt.Format("2006-01-02T15:04:05Z")
		}
		_, _ = fmt.Fprintf(tw, "%d\t%s\t%s\t%d\t%s\t%s\t%s\n", r.ID, r.DocID, r.TenantID, r.AttemptEpoch, r.FailureClass, replayed, r.ErrorReason)
	}
	_ = tw.Flush()
	return 0
}

func runDLQInspect(ctx context.Context, defaultDBURL string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("dlq inspect", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dbURL := fs.String("database-url", defaultDBURL, "Postgres connection string")
	asJSON := fs.Bool("json", false, "Emit JSON output")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		_, _ = fmt.Fprintln(stderr, "usage: riftctl dlq inspect <doc_id>")
		return 2
	}
	docID, err := uuid.Parse(fs.Arg(0))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "invalid doc_id %q: %v\n", fs.Arg(0), err)
		return 2
	}

	store, closeDB, err := openStore(ctx, *dbURL)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	defer closeDB()

	info, err := store.InspectDLQ(ctx, docID)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "inspect dlq: %v\n", err)
		return 1
	}

	if *asJSON {
		if err := json.NewEncoder(stdout).Encode(info); err != nil {
			_, _ = fmt.Fprintf(stderr, "encode json: %v\n", err)
			return 1
		}
		return 0
	}

	_, _ = fmt.Fprintf(stdout, "doc_id: %s\n", info.DocID)
	_, _ = fmt.Fprintf(stdout, "tenant_id: %s\n", info.TenantID)
	_, _ = fmt.Fprintf(stdout, "doc_type: %s\n", info.DocType)
	_, _ = fmt.Fprintf(stdout, "status: %s\n", info.Status)
	_, _ = fmt.Fprintf(stdout, "attempt_epoch: %d\n", info.AttemptEpoch)
	_, _ = fmt.Fprintf(stdout, "s3_uri: %s\n", info.S3URI)
	_, _ = fmt.Fprintf(stdout, "sha256: %s\n", info.SHA256)
	_, _ = fmt.Fprintf(stdout, "dlq_history: %d record(s)\n", len(info.History))
	for _, h := range info.History {
		_, _ = fmt.Fprintf(stdout, "  - id=%d epoch=%d class=%s source=%s reason=%q replayed_at=%v\n",
			h.ID, h.AttemptEpoch, h.FailureClass, h.SourceTopic, h.ErrorReason, h.ReplayedAt)
	}
	if info.Extraction != nil {
		_, _ = fmt.Fprintf(stdout, "extraction_result: epoch=%d type=%s parser=%s violations=%v json=%s\n",
			info.Extraction.AttemptEpoch, info.Extraction.DetectedType, info.Extraction.ParserVersion,
			info.Extraction.ViolationCodes, string(info.Extraction.ExtractedJSON))
	} else {
		_, _ = fmt.Fprintln(stdout, "extraction_result: none")
	}
	return 0
}

func parseFlags(fs *flag.FlagSet, args []string) error {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if len(a) > 1 && a[0] == '-' {
			flags = append(flags, a)
			// Consume next arg as value unless it uses '=' or is a bool flag.
			if !hasEquals(a) && i+1 < len(args) {
				name := a[1:]
				if len(name) > 0 && name[0] == '-' {
					name = name[1:]
				}
				if f := fs.Lookup(name); f != nil {
					if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); !ok || !bf.IsBoolFlag() {
						i++
						flags = append(flags, args[i])
					}
				}
			}
			continue
		}
		pos = append(pos, a)
	}
	return fs.Parse(append(flags, pos...))
}

func hasEquals(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == '=' {
			return true
		}
	}
	return false
}

func runDLQReplay(ctx context.Context, defaultDBURL string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("dlq replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dbURL := fs.String("database-url", defaultDBURL, "Postgres connection string")
	lane := fs.String("lane", "fast", "Target lane (fast|ocr)")
	tenant := fs.String("tenant", "", "Replay all pending DLQ documents for tenant")
	limit := fs.Int("limit", 100, "Maximum documents to replay for --tenant")
	dryRun := fs.Bool("dry-run", false, "Print target count without mutating DB")
	asJSON := fs.Bool("json", false, "Emit JSON output")
	if err := parseFlags(fs, args); err != nil {
		return 2
	}

	var targetTopic string
	switch *lane {
	case "fast":
		targetTopic = dlq.TopicIngestedFast
	case "ocr":
		targetTopic = dlq.TopicIngestedOCR
	default:
		_, _ = fmt.Fprintf(stderr, "invalid --lane %q (want fast or ocr)\n", *lane)
		return 2
	}

	store, closeDB, err := openStore(ctx, *dbURL)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	defer closeDB()

	if *tenant != "" {
		records, err := store.ListDLQ(ctx, dlq.DLQFilter{
			TenantID:    *tenant,
			PendingOnly: true,
			Limit:       *limit,
		})
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "list pending dlq: %v\n", err)
			return 1
		}
		// Deduplicate by doc_id in case a document has multiple pending DLQ entries.
		seen := make(map[uuid.UUID]struct{}, len(records))
		var docIDs []uuid.UUID
		for _, r := range records {
			if _, ok := seen[r.DocID]; !ok {
				seen[r.DocID] = struct{}{}
				docIDs = append(docIDs, r.DocID)
			}
		}

		if *dryRun {
			if *asJSON {
				_ = json.NewEncoder(stdout).Encode(map[string]any{
					"dry_run":      true,
					"tenant_id":    *tenant,
					"target_topic": targetTopic,
					"target_count": len(docIDs),
				})
				return 0
			}
			_, _ = fmt.Fprintf(stdout, "dry-run: %d document(s) would be replayed to %s\n", len(docIDs), targetTopic)
			return 0
		}

		replayed := 0
		for _, id := range docIDs {
			if _, err := store.ReplayDocument(ctx, id, targetTopic); err != nil {
				if errors.Is(err, dlq.ErrNotReplayable) {
					continue
				}
				_, _ = fmt.Fprintf(stderr, "replay %s: %v\n", id, err)
				return 1
			}
			replayed++
		}
		if *asJSON {
			_ = json.NewEncoder(stdout).Encode(map[string]any{
				"tenant_id":    *tenant,
				"target_topic": targetTopic,
				"replayed":     replayed,
			})
			return 0
		}
		_, _ = fmt.Fprintf(stdout, "replayed %d document(s) to %s\n", replayed, targetTopic)
		return 0
	}

	if fs.NArg() != 1 {
		_, _ = fmt.Fprintln(stderr, "usage: riftctl dlq replay <doc_id> [--lane fast|ocr] OR --tenant <id> [--limit 100] [--dry-run]")
		return 2
	}
	docID, err := uuid.Parse(fs.Arg(0))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "invalid doc_id %q: %v\n", fs.Arg(0), err)
		return 2
	}

	if *dryRun {
		_, _ = fmt.Fprintf(stdout, "dry-run: 1 document (%s) would be replayed to %s\n", docID, targetTopic)
		return 0
	}

	newEpoch, err := store.ReplayDocument(ctx, docID, targetTopic)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "replay dlq: %v\n", err)
		return 1
	}

	if *asJSON {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"doc_id":        docID,
			"attempt_epoch": newEpoch,
			"target_topic":  targetTopic,
		})
		return 0
	}
	_, _ = fmt.Fprintf(stdout, "replayed %s attempt_epoch=%d topic=%s\n", docID, newEpoch, targetTopic)
	return 0
}
