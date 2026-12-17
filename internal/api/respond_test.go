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
		name     string
		status   int
		in       any
		wantBody string
	}{
		{"ok", http.StatusOK, payload{CameraID: "cam-1", Online: true}, `{"camera_id":"cam-1","online":true}` + "\n"},
		{"accepted", http.StatusAccepted, payload{CameraID: "cam-2"}, `{"camera_id":"cam-2","online":false}` + "\n"},
		{"encode failure keeps the status and writes nothing", http.StatusAccepted, make(chan int), ""},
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
			if got := rec.Body.String(); got != tt.wantBody {
				t.Errorf("body = %q, want %q", got, tt.wantBody)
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
