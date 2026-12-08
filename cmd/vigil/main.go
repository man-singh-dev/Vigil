// Command vigil runs the camera heartbeat and event ingestion server.
package main

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/man-singh-dev/vigil/internal/api"
	"github.com/man-singh-dev/vigil/internal/config"
)

// HTTP server timeouts.Without them,slow or idle clients can hold connections (and goroutines) open forever.
const (
	readHeaderTimeout = 5 * time.Second  // max time to receive request headers
	readTimeout       = 10 * time.Second // max time to read the whole request
	writeTimeout      = 10 * time.Second // max time to write the response
	idleTimeout       = 60 * time.Second // max keep-alive wait between requests
)

func main() {
	// Set the logger first so every log line, including startup errors,is JSON
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	if err := run(); err != nil {
		slog.Error("vigil exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	h := api.NewHandler()
	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           h.Routes(),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	slog.Info("server starting", "addr", cfg.Addr)
	// ListenAndServe only returns on failure (e.g. port already in use).
	if err := srv.ListenAndServe(); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}
