package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHeartbeat(t *testing.T) {
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	const valid = `{"camera_id":"cam-000123","ts":"2026-12-01T09:59:30Z"}`

	tests := []struct {
		name         string
		body         string
		reject       bool
		wantStatus   int
		wantKey      string // "status" for success, "error" for failures
		wantMsg      string // substring expected in that key's value
		wantCameraID string // "" = the submitter must not be called
	}{
		{
			name:         "valid",
			body:         valid,
			wantStatus:   http.StatusAccepted,
			wantKey:      "status",
			wantMsg:      "accepted",
			wantCameraID: "cam-000123",
		},
		{
			name:         "queue full",
			body:         valid,
			reject:       true,
			wantStatus:   http.StatusTooManyRequests,
			wantKey:      "error",
			wantMsg:      "server busy, retry later",
			wantCameraID: "cam-000123",
		},
		{
			name:       "malformed JSON",
			body:       `{"camera_id": cam-1}`,
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "malformed JSON",
		},
		{
			name:       "unknown field",
			body:       `{"camera_id":"cam-1","ts":"2026-12-01T10:00:00Z","battery":90}`,
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    `unknown field "battery"`,
		},
		{
			name:       "missing camera_id",
			body:       `{"ts":"2026-12-01T10:00:00Z"}`,
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "camera_id is required",
		},
		{
			name:       "ts too far in the future",
			body:       `{"camera_id":"cam-1","ts":"2026-12-01T10:05:00Z"}`,
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "ts is too far in the future",
		},
		{
			name:       "trailing data",
			body:       `{"camera_id":"a","ts":"2026-12-01T10:00:00Z"}{"x":1}`,
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "single JSON object",
		},
		{
			name:       "body over the limit",
			body:       `{"camera_id":"` + strings.Repeat("a", maxBodyBytes) + `"}`,
			wantStatus: http.StatusRequestEntityTooLarge,
			wantKey:    "error",
			wantMsg:    "must not exceed",
		},
		{
			name:       "empty body",
			body:       "",
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "request body is empty",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sub := &fakeSubmitter{reject: tt.reject}
			h := NewHandler(sub)
			h.now = func() time.Time { return fixedNow }

			req := httptest.NewRequest(http.MethodPost, "/v1/heartbeat", strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			h.Routes().ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", ct)
			}
			if tt.reject {
				if ra := rec.Header().Get("Retry-After"); ra != "1" {
					t.Errorf("Retry-After = %q, want 1", ra)
				}
			}
			var got map[string]string
			if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			if !strings.Contains(got[tt.wantKey], tt.wantMsg) {
				t.Errorf("body[%q] = %q, want it to contain %q", tt.wantKey, got[tt.wantKey], tt.wantMsg)
			}

			if tt.wantCameraID == "" {
				if len(sub.jobs) != 0 {
					t.Fatalf("submitter got %d jobs, want 0", len(sub.jobs))
				}
				return
			}
			if len(sub.jobs) != 1 {
				t.Fatalf("submitter got %d jobs, want 1", len(sub.jobs))
			}
			j := sub.jobs[0]
			if j.Heartbeat == nil || j.Event != nil {
				t.Fatalf("job = %+v, want only Heartbeat set", j)
			}
			if j.Heartbeat.CameraID != tt.wantCameraID {
				t.Errorf("CameraID = %q, want %q", j.Heartbeat.CameraID, tt.wantCameraID)
			}
			if !j.ReceivedAt.Equal(fixedNow) {
				t.Errorf("ReceivedAt = %v, want %v", j.ReceivedAt, fixedNow)
			}
		})
	}
}
