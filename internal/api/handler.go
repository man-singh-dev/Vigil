package api

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/ingest"
)

const readyMaxQueuePct = 90

type Queue interface {
	TrySubmit(ingest.Job) bool
	Len() int
	Cap() int
}

type Handler struct {
	now          func() time.Time
	queue        Queue
	cameras      Cameras
	shuttingDown atomic.Bool
}

func NewHandler(q Queue, c Cameras) *Handler {
	return &Handler{now: time.Now, queue: q, cameras: c}
}

func (h *Handler) SetNotReady() {
	h.shuttingDown.Store(true)
}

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
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "server busy, retry later")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}
