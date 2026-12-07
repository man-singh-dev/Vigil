package api

import (
	"net/http"
	"time"
)

// Handler holds the dependencies Vigil's HTTP endpoints need
type Handler struct {
	now func() time.Time // the clock; tests replace it with a fixed time
}

// NewHandler returns a ready-to-use Handler
func NewHandler() *Handler {
	return &Handler{now: time.Now}
}

// Routes returns an http.Handler with every Vigil endpoint registered
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("POST /v1/heartbeat", h.handleHeartbeat)
	mux.HandleFunc("POST /v1/events", h.handleEvent)
	return mux
}

// handleHealthz reports that the process is alive..it must not depend on the databse or the queue:a livenesss check should only fail when the process itself is broken
func (h *Handler) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
