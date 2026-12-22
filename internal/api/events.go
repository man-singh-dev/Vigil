package api

import (
	"net/http"

	"github.com/man-singh-dev/vigil/internal/ingest"
	"github.com/man-singh-dev/vigil/internal/model"
)

func (h *Handler) handleEvent(w http.ResponseWriter, r *http.Request) {
	var ev model.Event
	if status, msg, ok := decodeJSON(w, r, &ev); !ok {
		h.invalid.Add(1)
		writeError(w, status, msg)
		return
	}
	now := h.now()
	if err := ev.Validate(now); err != nil {
		h.invalid.Add(1)
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if h.events != nil && !h.events.AcceptingEvents() {
		h.unavailable.Add(1)
		w.Header().Set("Retry-After", unavailableRetryAfter)
		writeError(w, http.StatusServiceUnavailable, "event storage unavailable, retry later")
		return
	}
	h.enqueue(w, ingest.Job{Event: &ev, ReceivedAt: now})
}
