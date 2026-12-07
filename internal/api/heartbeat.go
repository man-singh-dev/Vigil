package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/man-singh-dev/vigil/internal/model"
)

// maxBodyBytes caps every request body so one client can't exhaust memory
const maxBodyBytes = 1 << 20 // 1 MB

// handleHeartbeat accepts a camera's "I'm alive" signal
func (h *Handler) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var hb model.Heartbeat
	if status, msg, ok := decodeJSON(w, r, &hb); !ok {
		writeError(w, status, msg)
		return
	}
	if err := hb.Validate(h.now()); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	slog.Info("heartbeat received", "camera_id", hb.CameraID, "ts", hb.TS)
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

// decodeJSON reads exactly one JSON object from the request body into dst on failure, it writes an error to w and returns false & on success it returns true
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) (status int, msg string, ok bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		status, msg := describeDecodeError(err)
		return status, msg, false
	}

	// A second Decode must hit EOF anything else means extra data after the first object 
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return http.StatusRequestEntityTooLarge, tooLargeMsg, false
		}
		return http.StatusBadRequest, "request body must contain a single JSON object", false
	}
	return 0, "", true
}

var tooLargeMsg = fmt.Sprintf("request body must not exceed %d bytes", maxBodyBytes)

// describeDecodeError turns a json.Decoder error into a status and message
func describeDecodeError(err error) (int, string) {
	var (
		maxErr    *http.MaxBytesError
		syntaxErr *json.SyntaxError
		typeErr   *json.UnmarshalTypeError
	)
	switch {
	case errors.As(err, &maxErr):
		return http.StatusRequestEntityTooLarge, tooLargeMsg
	case errors.Is(err, io.EOF):
		return http.StatusBadRequest, "request body is empty"
	case errors.As(err, &syntaxErr):
		return http.StatusBadRequest, fmt.Sprintf("malformed JSON at byte %d", syntaxErr.Offset)
	case errors.Is(err, io.ErrUnexpectedEOF):
		return http.StatusBadRequest, "malformed JSON: body ended early"
	case errors.As(err, &typeErr):
		return http.StatusBadRequest, fmt.Sprintf("field %q has the wrong type", typeErr.Field)
	case strings.HasPrefix(err.Error(), "json: unknown field "):
		// encoding/json has no typed error for this, so we match the text.
		field := strings.TrimPrefix(err.Error(), "json: unknown field ")
		return http.StatusBadRequest, "unknown field " + field
	default:
		return http.StatusBadRequest, "invalid JSON body"
	}
}
