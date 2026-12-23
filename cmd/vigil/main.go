package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/man-singh-dev/vigil/internal/api"
	"github.com/man-singh-dev/vigil/internal/config"
	"github.com/man-singh-dev/vigil/internal/ingest"
	"github.com/man-singh-dev/vigil/internal/registry"
	"github.com/man-singh-dev/vigil/internal/store"
)

const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second
)

const shutdownTimeout = 10 * time.Second

const drainTimeout = 10 * time.Second

// mongoConnectTimeout bounds the startup connect and ping; vigil fails fast if mongodb is down
const mongoConnectTimeout = 5 * time.Second

const mongoCloseTimeout = 5 * time.Second

// ensureIndexesTimeout is longer than the connect timeout because building indexes on a large collection takes time
const ensureIndexesTimeout = 10 * time.Second

// batcherCloseTimeout leaves room for the final flushes, each bounded by the store's 5s flush timeout
const batcherCloseTimeout = 10 * time.Second

// debugShutdownTimeout is short because a running profile is not worth delaying the exit
const debugShutdownTimeout = 2 * time.Second

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	if err := run(); err != nil {
		slog.Error("vigil exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	connectCtx, cancelConnect := context.WithTimeout(ctx, mongoConnectTimeout)
	defer cancelConnect()
	st, err := store.Connect(connectCtx, cfg.MongoURI, cfg.MongoDB)
	if err != nil {
		return fmt.Errorf("connect mongodb: %w", err)
	}
	slog.Info("mongodb connected", "db", cfg.MongoDB)

	indexCtx, cancelIndex := context.WithTimeout(ctx, ensureIndexesTimeout)
	defer cancelIndex()
	if err := st.EnsureIndexes(indexCtx, cfg.EventTTL); err != nil {
		return fmt.Errorf("ensure indexes: %w", err)
	}
	slog.Info("mongodb indexes ready", "event_ttl", cfg.EventTTL.String())

	batcher := store.NewBatcher(st, store.BatcherConfig{
		Size:             cfg.BatchSize,
		Interval:         cfg.BatchInterval,
		Retries:          cfg.FlushRetries,
		BreakerThreshold: cfg.BreakerThreshold,
		BreakerCooldown:  cfg.BreakerCooldown,
		BufferSize:       cfg.BufferSize,
	})
	batcher.Start()

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	reg := registry.New(cfg.Shards, cfg.OfflineAfter)
	go reg.RunOfflineTracker(ctx, cfg.OfflineAfter/3, time.Now)
	pool := ingest.NewPool(cfg.Workers, cfg.QueueSize, processor{reg: reg, events: batcher})
	pool.Start(context.Background())

	h := api.NewHandler(pool, reg, batcher)
	publishMetrics(h, pool, reg, batcher)

	debugSrv := newDebugServer(cfg.PprofAddr)
	go serveDebug(debugSrv)
	// deferred so the metrics stay visible until everything else has stopped
	defer func() {
		debugCtx, cancelDebug := context.WithTimeout(context.Background(), debugShutdownTimeout)
		defer cancelDebug()
		if err := debugSrv.Shutdown(debugCtx); err != nil {
			slog.Warn("debug server shutdown", "err", err)
		}
	}()

	srv := &http.Server{
		Handler:           h.Routes(),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	slog.Info("server starting", "addr", ln.Addr().String(), "workers", cfg.Workers, "queue_size", cfg.QueueSize, "shards", cfg.Shards, "offline_after", cfg.OfflineAfter.String(), "flush_retries", cfg.FlushRetries, "breaker_threshold", cfg.BreakerThreshold, "breaker_cooldown", cfg.BreakerCooldown.String(), "buffer_size", cfg.BufferSize)
	serveErr := serve(ctx, srv, ln, h.SetNotReady)

	slog.Info("drain started", "queued", pool.Len())
	start := time.Now()
	drainCtx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	defer cancel()
	if err := pool.Shutdown(drainCtx); err != nil {
		return errors.Join(serveErr, fmt.Errorf("drain queue: %w", err))
	}
	slog.Info("drain complete", "took", time.Since(start).String(), "cameras", reg.Len())

	flushCtx, cancelFlush := context.WithTimeout(context.Background(), batcherCloseTimeout)
	defer cancelFlush()
	if err := batcher.Close(flushCtx); err != nil {
		return errors.Join(serveErr, fmt.Errorf("flush events: %w", err))
	}
	slog.Info("events stored", "written", batcher.Written(), "duplicates", batcher.Duplicates(), "failed", batcher.Failed(), "retries", batcher.Retries(), "buffered", batcher.Buffered(), "dropped", batcher.Dropped(), "unsaved", batcher.Unsaved())

	closeCtx, cancelClose := context.WithTimeout(context.Background(), mongoCloseTimeout)
	defer cancelClose()
	if err := st.Close(closeCtx); err != nil {
		return errors.Join(serveErr, fmt.Errorf("close mongodb: %w", err))
	}
	return serveErr
}

func serve(ctx context.Context, srv *http.Server, ln net.Listener, beforeShutdown func()) error {
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}

	slog.Info("shutdown started")
	start := time.Now()
	if beforeShutdown != nil {
		beforeShutdown()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-errCh; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}

	slog.Info("shutdown complete", "took", time.Since(start).String())
	return nil
}
