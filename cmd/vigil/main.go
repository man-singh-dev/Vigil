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
)

const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second
)

const shutdownTimeout = 10 * time.Second

const drainTimeout = 10 * time.Second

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

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	pool := ingest.NewPool(cfg.Workers, cfg.QueueSize, logProcessor{})
	pool.Start(context.Background())

	h := api.NewHandler(pool)
	srv := &http.Server{
		Handler:           h.Routes(),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	slog.Info("server starting", "addr", ln.Addr().String(), "workers", cfg.Workers, "queue_size", cfg.QueueSize)
	serveErr := serve(ctx, srv, ln, h.SetNotReady)

	slog.Info("drain started", "queued", pool.Len())
	start := time.Now()
	drainCtx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	defer cancel()
	if err := pool.Shutdown(drainCtx); err != nil {
		return errors.Join(serveErr, fmt.Errorf("drain queue: %w", err))
	}
	slog.Info("drain complete", "took", time.Since(start).String())
	return serveErr
}

type logProcessor struct{}

func (logProcessor) Process(_ context.Context, j ingest.Job) {
	switch {
	case j.Heartbeat != nil:
		slog.Info("heartbeat", "camera_id", j.Heartbeat.CameraID)
	case j.Event != nil:
		slog.Info("event", "camera_id", j.Event.CameraID, "event_id", j.Event.EventID, "type", j.Event.Type)
	}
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
