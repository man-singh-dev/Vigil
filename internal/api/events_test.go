package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// eventJSON builds an event body; extra is spliced in as raw JSON fields.
func eventJSON(eventID, typ, extra string) string {
	body := fmt.Sprintf(`{"event_id":%q,"camera_id":"cam-1","type":%q,"ts":"2026-12-01T09:59:30Z"`, eventID, typ)
	if extra != "" {
		body += "," + extra
	}
	return body + "}"
}

// tooManyMeta returns a "meta" field with 17 keys (the limit is 16).
func tooManyMeta() string {
	pairs := make([]string, 17)
	for i := range pairs {
		pairs[i] = fmt.Sprintf(`"k%d":"v"`, i)
	}
	return `"meta":{` + strings.Join(pairs, ",") + `}`
}

func TestEvents(t *testing.T) {
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name        string
		method      string
		body        string
		reject      bool
		wantStatus  int
		wantKey     string // JSON key to check; "" = body is not JSON (e.g. 405)
		wantMsg     string // substring expected in that key's value
		wantEventID string // "" = the submitter must not be called
	}{
		{
			name:        "valid event",
			method:      http.MethodPost,
			body:        eventJSON("evt-1", "motion_detected", ""),
			wantStatus:  http.StatusAccepted,
			wantKey:     "status",
			wantMsg:     "accepted",
			wantEventID: "evt-1",
		},
		{
			name:        "valid event with meta",
			method:      http.MethodPost,
			body:        eventJSON("evt-2", "person_detected", `"meta":{"zone":"entrance"}`),
			wantStatus:  http.StatusAccepted,
			wantKey:     "status",
			wantMsg:     "accepted",
			wantEventID: "evt-2",
		},
		{
			name:        "queue full",
			method:      http.MethodPost,
			body:        eventJSON("evt-7", "motion_detected", ""),
			reject:      true,
			wantStatus:  http.StatusTooManyRequests,
			wantKey:     "error",
			wantMsg:     "server busy, retry later",
			wantEventID: "evt-7",
		},
		{
			name:       "missing event_id",
			method:     http.MethodPost,
			body:       eventJSON("", "motion_detected", ""),
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "event_id is required",
		},
		{
			name:       "event_id too long",
			method:     http.MethodPost,
			body:       eventJSON(strings.Repeat("e", 65), "motion_detected", ""),
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "id longer than 64 characters",
		},
		{
			name:       "unknown type",
			method:     http.MethodPost,
			body:       eventJSON("evt-3", "alien_detected", ""),
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "unknown event type",
		},
		{
			name:       "too many meta keys",
			method:     http.MethodPost,
			body:       eventJSON("evt-4", "tamper", tooManyMeta()),
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "meta has more than 16 keys",
		},
		{
			name:       "meta with non-string value",
			method:     http.MethodPost,
			body:       eventJSON("evt-5", "tamper", `"meta":{"zone":5}`),
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    "has the wrong type",
		},
		{
			name:       "unknown top-level field",
			method:     http.MethodPost,
			body:       eventJSON("evt-6", "tamper", `"severity":"high"`),
			wantStatus: http.StatusBadRequest,
			wantKey:    "error",
			wantMsg:    `unknown field "severity"`,
		},
		{
			name:       "GET not allowed",
			method:     http.MethodGet,
			wantStatus: http.StatusMethodNotAllowed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sub := &fakeSubmitter{reject: tt.reject}
			h := NewHandler(sub)
			h.now = func() time.Time { return fixedNow }

			req := httptest.NewRequest(tt.method, "/v1/events", strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			h.Routes().ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d (body: %q)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if tt.reject {
				if ra := rec.Header().Get("Retry-After"); ra != "1" {
					t.Errorf("Retry-After = %q, want 1", ra)
				}
			}
			if tt.wantKey != "" {
				if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
					t.Errorf("Content-Type = %q, want application/json", ct)
				}
				var got map[string]string
				if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
					t.Fatalf("decode body: %v", err)
				}
				if !strings.Contains(got[tt.wantKey], tt.wantMsg) {
					t.Errorf("body[%q] = %q, want it to contain %q", tt.wantKey, got[tt.wantKey], tt.wantMsg)
				}
			}

			if tt.wantEventID == "" {
				if len(sub.jobs) != 0 {
					t.Fatalf("submitter got %d jobs, want 0", len(sub.jobs))
				}
				return
			}
			if len(sub.jobs) != 1 {
				t.Fatalf("submitter got %d jobs, want 1", len(sub.jobs))
			}
			j := sub.jobs[0]
			if j.Event == nil || j.Heartbeat != nil {
				t.Fatalf("job = %+v, want only Event set", j)
			}
			if j.Event.EventID != tt.wantEventID {
				t.Errorf("EventID = %q, want %q", j.Event.EventID, tt.wantEventID)
			}
			if !j.ReceivedAt.Equal(fixedNow) {
				t.Errorf("ReceivedAt = %v, want %v", j.ReceivedAt, fixedNow)
			}
		})
	}
}
