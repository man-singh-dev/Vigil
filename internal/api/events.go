package api

import (
	"log/slog"
	"net/http"

	"github.com/man-singh-dev/vigil/internal/model"
)

// handleEvent accepts something that happened on a camera, e.g. motion detected.
func (h *Handler) handleEvent(w http.ResponseWriter, r *http.Request) {
	var ev model.Event
	if status, msg, ok := decodeJSON(w, r, &ev); !ok {
		writeError(w, status, msg)
		return
	}
	if err := ev.Validate(h.now()); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	slog.Info("event received", "camera_id", ev.CameraID, "event_id", ev.EventID, "type", ev.Type)
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}
