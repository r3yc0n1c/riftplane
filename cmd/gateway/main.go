package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/r3yc0n1c/riftplane/internal/aimd"
	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/storage"
	"github.com/r3yc0n1c/riftplane/internal/telemetry"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	shutdownTracing, err := telemetry.InitTracing(ctx, "gateway")
	if err != nil {
		log.Fatalf("init tracing: %v", err)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(shutCtx)
	}()

	var throttleDir string
	flag.StringVar(&throttleDir, "throttle-dir", envOr("THROTTLE_DIR", "/etc/riftplane/throttles"), "Directory containing tenants.json ConfigMap mount.")
	flag.Parse()

	listenAddr := envOr("GRPC_ADDR", ":50051")
	httpAddr := envOr("HTTP_ADDR", ":8080")
	pgDSN := envOr("DATABASE_URL", "postgres://riftplane:riftplane@localhost:5432/riftplane?sslmode=disable")
	minioEndpoint := envOr("MINIO_ENDPOINT", "localhost:9000")
	minioAccessKey := envOr("MINIO_ACCESS_KEY", "minioadmin")
	minioSecretKey := envOr("MINIO_SECRET_KEY", "minioadmin")
	minioBucket := envOr("MINIO_BUCKET", "riftplane-raw")
	minioUseSSL := os.Getenv("MINIO_USE_SSL") == "true"

	pool, err := pgxpool.New(ctx, pgDSN)
	if err != nil {
		log.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	mc, err := minio.New(minioEndpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(minioAccessKey, minioSecretKey, ""),
		Secure: minioUseSSL,
	})
	if err != nil {
		log.Fatalf("init minio client: %v", err)
	}

	limiter := aimd.NewLimiter()
	if throttleDir != "" {
		if info, err := os.Stat(throttleDir); err == nil && info.IsDir() {
			tw := aimd.NewThrottleWatcher(throttleDir, limiter)
			go func() {
				if err := tw.Run(ctx); err != nil {
					log.Printf("throttle watcher stopped: %v", err)
				}
			}()
		}
	}
	uploader := storage.NewClaimCheckUploader(mc, minioBucket)
	store := outbox.NewStore(pool)
	srv := NewServer(limiter, uploader, store)
	gs := NewGRPCServer(srv)

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	metrics := telemetry.NewMetrics(reg)
	srv.SetMetrics(metrics)
	readyCheck := func(rctx context.Context) error {
		if err := pool.Ping(rctx); err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		exists, err := mc.BucketExists(rctx, minioBucket)
		if err != nil {
			return fmt.Errorf("minio: %w", err)
		}
		if !exists {
			return fmt.Errorf("minio: bucket %s not found", minioBucket)
		}
		return nil
	}
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	httpSrv := &http.Server{
		Addr:      httpAddr,
		Handler:   NewHTTPHandler(srv, metrics, readyCheck),
		Protocols: &protocols,
	}

	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", listenAddr, err)
	}

	go func() {
		log.Printf("riftplane http/2 gateway listening on %s", httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http serve: %v", err)
		}
	}()

	go func() {
		<-ctx.Done()
		log.Println("shutting down gateway gracefully...")
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
		gs.GracefulStop()
	}()

	log.Printf("riftplane gateway listening on %s", listenAddr)
	if err := gs.Serve(lis); err != nil {
		log.Fatalf("grpc serve: %v", err)
	}
}
