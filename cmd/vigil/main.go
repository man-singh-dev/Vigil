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
)

const (
	readHeaderTimeout = 5 * time.Second  // slowloris: clients trickling headers
	readTimeout       = 10 * time.Second // slow request bodies
	writeTimeout      = 10 * time.Second // clients that stop reading the response
	idleTimeout       = 60 * time.Second // idle keep-alive connections piling up
)

// shutdownTimeout is how long in-flight requests get to finish after a shutdown signal before shutdown gives up
const shutdownTimeout = 10 * time.Second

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

	h := api.NewHandler()
	srv := &http.Server{
		Handler:           h.Routes(),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	slog.Info("server starting", "addr", ln.Addr().String())
	return serve(ctx, srv, ln)
}

// serve runs srv on ln until ctx is canceled, then shuts down gracefully it stops accepting new connections and waits for in-flight requests
func serve(ctx context.Context, srv *http.Server, ln net.Listener) error {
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
