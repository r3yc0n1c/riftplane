package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/r3yc0n1c/riftplane/internal/outbox"
	"github.com/r3yc0n1c/riftplane/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	dsn := envOr("POSTGRES_DSN", "postgres://riftplane:riftplane@localhost:5432/riftplane?sslmode=disable")
	brokers := strings.Split(envOr("REDPANDA_BROKERS", "localhost:9092"), ",")
	httpAddr := envOr("HTTP_ADDR", ":8081")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	shutdownTracing, err := telemetry.InitTracing(ctx, "relay")
	if err != nil {
		logger.Error("init tracing failed", "err", err)
		os.Exit(1)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(shutCtx)
	}()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		logger.Error("pgxpool.New failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	producer, err := outbox.NewKgoProducer(brokers)
	if err != nil {
		logger.Error("NewKgoProducer failed", "err", err)
		os.Exit(1)
	}
	defer producer.Close()

	metrics := outbox.NewRelayMetrics(nil)
	metrics.Registry.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	relay := outbox.NewRelay(pool, producer,
		outbox.WithLogger(logger),
		outbox.WithRelayMetrics(metrics),
	)
	cleaner := outbox.NewCleaner(pool, outbox.WithCleanerLogger(logger))
	go func() {
		_ = cleaner.Run(ctx)
	}()

	srv := &http.Server{
		Addr:    httpAddr,
		Handler: newMux(relay, pool, metrics),
	}
	go func() {
		logger.Info("relay health server listening", "addr", httpAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("health server failed", "err", err)
		}
	}()

	logger.Info("outbox relay starting", "brokers", brokers)
	if err := relay.Run(ctx); err != nil {
		logger.Error("relay exited with error", "err", err)
		os.Exit(1)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	logger.Info("outbox relay stopped cleanly")
}

func newMux(relay *outbox.Relay, pool *pgxpool.Pool, metrics *outbox.RelayMetrics) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !relay.Ready() {
			http.Error(w, "relay not ready", http.StatusServiceUnavailable)
			return
		}
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, "postgres unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready"))
	})
	return mux
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
