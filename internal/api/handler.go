package api

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/ingest"
)

// readyMaxQueuePct is the queue fill level, in percent, at which /readyz reports not ready so traffic shifts away before requests get 429s
const readyMaxQueuePct = 90

// Queue is the job queue the handlers submit to and /readyz inspects trySubmit must not block and returns false when the queue is full
type Queue interface {
	TrySubmit(ingest.Job) bool
	Len() int
	Cap() int
}

// Handler holds the dependencies Vigil's HTTP endpoints need
type Handler struct {
	now          func() time.Time // the clock; tests replace it with a fixed time
	queue        Queue
	shuttingDown atomic.Bool
}

// NewHandler returns a Handler that queues accepted requests on q
func NewHandler(q Queue) *Handler {
	return &Handler{now: time.Now, queue: q}
}

// SetNotReady makes /readyz fail so load balancers stop sending traffic before the server shuts down
func (h *Handler) SetNotReady() {
	h.shuttingDown.Store(true)
}

// Routes returns an http.Handler with every Vigil endpoint registered
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("GET /readyz", h.handleReadyz)
	mux.HandleFunc("POST /v1/heartbeat", h.handleHeartbeat)
	mux.HandleFunc("POST /v1/events", h.handleEvent)
	return mux
}

// handleHealthz reports that the process is alive..it must not depend on the databse or the queue:a livenesss check should only fail when the process itself is broken
func (h *Handler) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if h.shuttingDown.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready", "reason": "shutting down"})
		return
	}
	if h.queue.Len()*100 >= h.queue.Cap()*readyMaxQueuePct {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready", "reason": "queue nearly full"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// enqueue submits j and responds 202, or 429 if the queue is full so the camera backs off instead of the server buffering without limit
func (h *Handler) enqueue(w http.ResponseWriter, j ingest.Job) {
	if !h.queue.TrySubmit(j) {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "server busy, retry later")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}
