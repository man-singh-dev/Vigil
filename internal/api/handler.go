package api

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/ingest"
)

const readyMaxQueuePct = 90

// unavailableRetryAfter matches the default breaker cooldown so cameras resend after the next trial write
const unavailableRetryAfter = "10"

type Queue interface {
	TrySubmit(ingest.Job) bool
	Len() int
	Cap() int
}

// EventGate reports whether events can be stored right now
type EventGate interface {
	AcceptingEvents() bool
}

type Handler struct {
	now          func() time.Time
	queue        Queue
	cameras      Cameras
	events       EventGate
	shuttingDown atomic.Bool
	accepted     atomic.Int64
	rejected     atomic.Int64
	invalid      atomic.Int64
	unavailable  atomic.Int64
}

// NewHandler returns a Handler; a nil events gate always accepts events
func NewHandler(q Queue, c Cameras, events EventGate) *Handler {
	return &Handler{now: time.Now, queue: q, cameras: c, events: events}
}

func (h *Handler) SetNotReady() {
	h.shuttingDown.Store(true)
}

// Accepted returns how many requests were answered with 202
func (h *Handler) Accepted() int64 { return h.accepted.Load() }

// Rejected returns how many requests were answered with 429
func (h *Handler) Rejected() int64 { return h.rejected.Load() }

// Invalid returns how many requests were answered with 400 or 413
func (h *Handler) Invalid() int64 { return h.invalid.Load() }

// Unavailable returns how many events were answered with 503 because storage was unavailable
func (h *Handler) Unavailable() int64 { return h.unavailable.Load() }

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("GET /readyz", h.handleReadyz)
	mux.HandleFunc("GET /v1/cameras/{id}", h.handleGetCamera)
	mux.HandleFunc("GET /v1/cameras", h.handleListCameras)
	mux.HandleFunc("POST /v1/heartbeat", h.handleHeartbeat)
	mux.HandleFunc("POST /v1/events", h.handleEvent)
	return mux
}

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

func (h *Handler) enqueue(w http.ResponseWriter, j ingest.Job) {
	if !h.queue.TrySubmit(j) {
		h.rejected.Add(1)
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "server busy, retry later")
		return
	}
	h.accepted.Add(1)
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}
