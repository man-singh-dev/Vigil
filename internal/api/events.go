package api

import (
	"net/http"

	"github.com/man-singh-dev/vigil/internal/ingest"
	"github.com/man-singh-dev/vigil/internal/model"
)

// handleEvent accepts something that happened on a camera, e.g. motion detected.
func (h *Handler) handleEvent(w http.ResponseWriter, r *http.Request) {
	var ev model.Event
	if status, msg, ok := decodeJSON(w, r, &ev); !ok {
		writeError(w, status, msg)
		return
	}
	now := h.now()
	if err := ev.Validate(now); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.enqueue(w, ingest.Job{Event: &ev, ReceivedAt: now})
}
