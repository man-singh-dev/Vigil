package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestWriteJSON(t *testing.T) {
	type payload struct {
		CameraID string `json:"camera_id"`
		Online   bool   `json:"online"`
	}

	tests := []struct {
		name   string
		status int
		in     payload
	}{
		{"ok", http.StatusOK, payload{CameraID: "cam-1", Online: true}},
		{"accepted", http.StatusAccepted, payload{CameraID: "cam-2"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()

			writeJSON(rec, tt.status, tt.in)

			if rec.Code != tt.status {
				t.Errorf("status = %d, want %d", rec.Code, tt.status)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", ct)
			}
			var got payload
			if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
				t.Fatalf("decode body: %v (body: %q)", err, rec.Body.String())
			}
			if got != tt.in {
				t.Errorf("body = %+v, want %+v", got, tt.in)
			}
		})
	}
}

func TestWriteError(t *testing.T) {
	tests := []struct {
		name   string
		status int
		msg    string
	}{
		{"bad request", http.StatusBadRequest, "camera_id is required"},
		{"too many requests", http.StatusTooManyRequests, "queue full"},
		{"empty message", http.StatusInternalServerError, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()

			writeError(rec, tt.status, tt.msg)

			if rec.Code != tt.status {
				t.Errorf("status = %d, want %d", rec.Code, tt.status)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", ct)
			}
			// decode into a map so we also check the exact key name "error"
			var got map[string]string
			if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
				t.Fatalf("decode body: %v (body: %q)", err, rec.Body.String())
			}
			if len(got) != 1 || got["error"] != tt.msg {
				t.Errorf("body = %v, want map[error:%s]", got, tt.msg)
			}
		})
	}
}
func TestWriteJSONEncodeFailure(t *testing.T) {
	rec := httptest.NewRecorder()
	// channels can't be encoded as JSON,so Encode returns an error
	writeJSON(rec, http.StatusAccepted, make(chan int))

	// the status was already sent before encoding, so it stays 202.
	// using 202 (not 200) proves WriteHeader ran: a recorder defaults to 200
	if rec.Code != http.StatusAccepted {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusAccepted)
	}
	// encoder builds the whole output before writing, so nothing partial is sent
	if rec.Body.Len() != 0 {
		t.Errorf("body = %q, want empty", rec.Body.String())
	}
}
