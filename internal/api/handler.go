package api

import (
	"net/http"
	"time"

	"github.com/man-singh-dev/vigil/internal/ingest"
)

// Submitter queues jobs without blocking. It returns false when the queue is full
type Submitter interface {
	TrySubmit(ingest.Job) bool
}

// Handler holds the dependencies Vigil's HTTP endpoints need
type Handler struct {
	now func() time.Time // the clock; tests replace it with a fixed time
	sub Submitter
}

// NewHandler returns a Handler that queues accepted requests on sub
func NewHandler(sub Submitter) *Handler {
	return &Handler{now: time.Now, sub: sub}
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

// enqueue submits j and responds 202, or 429 if the queue is full so the camera backs off instead of the server buffering without limit
func (h *Handler) enqueue(w http.ResponseWriter, j ingest.Job) {
	if !h.sub.TrySubmit(j) {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "server busy, retry later")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}
