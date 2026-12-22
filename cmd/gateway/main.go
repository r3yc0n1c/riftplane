package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/r3yc0n1c/riftplane/internal/aimd"
	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/storage"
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

	listenAddr := envOr("GRPC_ADDR", ":50051")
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
	uploader := storage.NewClaimCheckUploader(mc, minioBucket)
	store := outbox.NewStore(pool)
	gs := NewGRPCServer(NewServer(limiter, uploader, store))

	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", listenAddr, err)
	}

	go func() {
		<-ctx.Done()
		log.Println("shutting down gRPC gateway gracefully...")
		gs.GracefulStop()
	}()

	log.Printf("riftplane gateway listening on %s", listenAddr)
	if err := gs.Serve(lis); err != nil {
		log.Fatalf("grpc serve: %v", err)
	}
}
