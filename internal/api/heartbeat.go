package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/man-singh-dev/vigil/internal/ingest"
	"github.com/man-singh-dev/vigil/internal/model"
)

const maxBodyBytes = 1 << 20

func (h *Handler) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var hb model.Heartbeat
	if status, msg, ok := decodeJSON(w, r, &hb); !ok {
		h.invalid.Add(1)
		writeError(w, status, msg)
		return
	}
	now := h.now()
	if err := hb.Validate(now); err != nil {
		h.invalid.Add(1)
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.enqueue(w, ingest.Job{Heartbeat: &hb, ReceivedAt: now})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) (status int, msg string, ok bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		status, msg := describeDecodeError(err)
		return status, msg, false
	}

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
		field := strings.TrimPrefix(err.Error(), "json: unknown field ")
		return http.StatusBadRequest, "unknown field " + field
	default:
		return http.StatusBadRequest, "invalid JSON body"
	}
}
