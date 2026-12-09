// Command vigil runs the camera heartbeat and event ingestion server.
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
	readHeaderTimeout = 5 * time.Second  // slowloris: clients trickling headers
	readTimeout       = 10 * time.Second // slow request bodies
	writeTimeout      = 10 * time.Second // clients that stop reading the response
	idleTimeout       = 60 * time.Second // idle keep-alive connections piling up
)

// shutdownTimeout is how long in-flight requests get to finish after a shutdown signal before shutdown gives up
const shutdownTimeout = 10 * time.Second

// drainTimeout bounds how long queued jobs get to finish once HTTP has stopped.
const drainTimeout = 10 * time.Second

func main() {
	// Set the logger first so every log line, including startup errors is JSON
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	if err := run(); err != nil {
		slog.Error("vigil exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	// ctx is canceled when the process receives Ctrl+C (os.Interrupt) or SIGTERM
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

	// Not the signal ctx: workers must keep running after the signal so they
	// can drain the queue. pool.Shutdown stops them.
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

	// HTTP is fully stopped here, so no new jobs can arrive while draining.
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

// logProcessor is a stand-in until the registry and store exist.
type logProcessor struct{}

func (logProcessor) Process(_ context.Context, j ingest.Job) {
	switch {
	case j.Heartbeat != nil:
		slog.Info("heartbeat", "camera_id", j.Heartbeat.CameraID)
	case j.Event != nil:
		slog.Info("event", "camera_id", j.Event.CameraID, "event_id", j.Event.EventID, "type", j.Event.Type)
	}
}

// serve runs srv on ln until ctx is canceled, then shuts down gracefully it stops accepting new connections and waits for in-flight requests
// beforeShutdown, if not nil, runs after ctx is canceled and before srv.Shutdown.
func serve(ctx context.Context, srv *http.Server, ln net.Listener, beforeShutdown func()) error {
	// Buffered so the goroutine can always send and exit, even if nobody is receiving any more  an unbuffered channel here could leak it
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	select {
	case err := <-errCh:
		// Serve stopped on its own before any shutdown signal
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

	// ctx is already canceled, so Shutdown needs a fresh context of its own.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	// Shutdown makes Serve return ErrServerClosed. Receiving it confirms the Serve goroutine has finished
	if err := <-errCh; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}

	slog.Info("shutdown complete", "took", time.Since(start).String())
	return nil
}
