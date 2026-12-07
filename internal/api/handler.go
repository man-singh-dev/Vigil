package api

import "net/http"

// handler holds the dependencies Vigil's HTTP endpoints need
type Handler struct{}

// NewHandler returns a ready-to-use Handler
func NewHandler() *Handler {
	return &Handler{}
}

// Routes returns an http.Handler with every Vigil endpoint registered
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	return mux
}

// handleHealthz reports that the process is alive..it must not depend on the databse or the queue:a livenesss check should only fail when the process itself is broken
func (h *Handler) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
