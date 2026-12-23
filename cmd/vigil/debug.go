package main

import (
	"errors"
	"expvar"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/man-singh-dev/vigil/internal/api"
	"github.com/man-singh-dev/vigil/internal/ingest"
	"github.com/man-singh-dev/vigil/internal/registry"
	"github.com/man-singh-dev/vigil/internal/store"
)

// debugWriteTimeout leaves room for a 30s cpu profile, which sends nothing until it ends
const debugWriteTimeout = 45 * time.Second

// newDebugServer uses its own mux so only the handlers listed here are reachable
func newDebugServer(addr string) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/debug/vars", expvar.Handler())
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      debugWriteTimeout,
		IdleTimeout:       idleTimeout,
	}
}

// serveDebug only logs its errors because debug tools must never take the service down
func serveDebug(srv *http.Server) {
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		slog.Error("debug server failed to start", "addr", srv.Addr, "err", err)
		return
	}
	slog.Info("debug server listening", "addr", ln.Addr().String())
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		slog.Error("debug server stopped", "err", err)
	}
}

// publishMetrics must be called once because expvar panics on a duplicate name
func publishMetrics(h *api.Handler, pool *ingest.Pool, reg *registry.Registry, batcher *store.Batcher) {
	expvar.Publish("vigil", expvar.Func(func() any {
		return map[string]any{
			"requests_accepted":    h.Accepted(),
			"requests_rejected":    h.Rejected(),
			"requests_invalid":     h.Invalid(),
			"requests_unavailable": h.Unavailable(),
			"queue_len":            pool.Len(),
			"queue_cap":            pool.Cap(),
			"worker_panics":        pool.Panics(),
			"cameras":              reg.Len(),
			"events_written":       batcher.Written(),
			"events_duplicates":    batcher.Duplicates(),
			"events_failed":        batcher.Failed(),
			"events_retries":       batcher.Retries(),
			"events_buffered":      batcher.Buffered(),
			"events_dropped":       batcher.Dropped(),
			"buffer_len":           batcher.BufferLen(),
			"breaker_state":        batcher.BreakerState(),
		}
	}))
}
