package api

import (
	"bytes"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/man-singh-dev/vigil/internal/ingest"
)

type fakeQueue struct {
	reject   bool
	jobs     []ingest.Job
	queued   int
	capacity int
}

func (f *fakeQueue) TrySubmit(j ingest.Job) bool {
	f.jobs = append(f.jobs, j)
	return !f.reject
}

func (f *fakeQueue) Len() int { return f.queued }
func (f *fakeQueue) Cap() int { return f.capacity }

type fakeGate struct{ accepting bool }

func (f fakeGate) AcceptingEvents() bool { return f.accepting }

// fakeAcceptQueue keeps no jobs so a growing slice doesn't show up in the benchmarks
type fakeAcceptQueue struct{}

func (fakeAcceptQueue) TrySubmit(ingest.Job) bool { return true }
func (fakeAcceptQueue) Len() int                  { return 0 }
func (fakeAcceptQueue) Cap() int                  { return 1 }

func TestRoutes(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		wantBody   map[string]string
		wantAllow  string
	}{
		{
			name:       "GET healthz",
			method:     http.MethodGet,
			path:       "/healthz",
			wantStatus: http.StatusOK,
			wantBody:   map[string]string{"status": "ok"},
		},
		{
			name:       "POST healthz not allowed",
			method:     http.MethodPost,
			path:       "/healthz",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  "GET, HEAD",
		},
		{
			name:       "unknown path",
			method:     http.MethodGet,
			path:       "/unknown",
			wantStatus: http.StatusNotFound,
		},
	}

	routes := NewHandler(&fakeQueue{}, nil, nil).Routes()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			rec := httptest.NewRecorder()

			routes.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body: %q)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if tt.wantAllow != "" {
				if got := rec.Header().Get("Allow"); got != tt.wantAllow {
					t.Errorf("Allow = %q, want %q", got, tt.wantAllow)
				}
			}
			if tt.wantBody != nil {
				if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
					t.Errorf("Content-Type = %q, want application/json", ct)
				}
				var got map[string]string
				if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
					t.Fatalf("decode body: %v (body: %q)", err, rec.Body.String())
				}
				if len(got) != len(tt.wantBody) || got["status"] != tt.wantBody["status"] {
					t.Errorf("body = %v, want %v", got, tt.wantBody)
				}
			}
		})
	}
}

func TestReadyz(t *testing.T) {
	tests := []struct {
		name         string
		queued       int
		shuttingDown bool
		wantStatus   int
		wantBody     map[string]string
	}{
		{
			name:       "ready",
			queued:     0,
			wantStatus: http.StatusOK,
			wantBody:   map[string]string{"status": "ready"},
		},
		{
			name:       "just below threshold",
			queued:     8,
			wantStatus: http.StatusOK,
			wantBody:   map[string]string{"status": "ready"},
		},
		{
			name:       "exactly at threshold",
			queued:     9,
			wantStatus: http.StatusServiceUnavailable,
			wantBody:   map[string]string{"status": "not ready", "reason": "queue nearly full"},
		},
		{
			name:         "shutting down",
			queued:       0,
			shuttingDown: true,
			wantStatus:   http.StatusServiceUnavailable,
			wantBody:     map[string]string{"status": "not ready", "reason": "shutting down"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHandler(&fakeQueue{queued: tt.queued, capacity: 10}, nil, nil)
			if tt.shuttingDown {
				h.SetNotReady()
			}

			req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
			rec := httptest.NewRecorder()
			h.Routes().ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			var got map[string]string
			if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			if !maps.Equal(got, tt.wantBody) {
				t.Errorf("body = %v, want %v", got, tt.wantBody)
			}

			rec = httptest.NewRecorder()
			h.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
			if rec.Code != http.StatusOK {
				t.Errorf("healthz status = %d, want %d whatever readiness says", rec.Code, http.StatusOK)
			}
		})
	}
}

func TestRequestCounters(t *testing.T) {
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		body         string
		reject       bool
		wantStatus   int
		wantAccepted int64
		wantRejected int64
		wantInvalid  int64
	}{
		{name: "accepted", body: eventJSON("evt-1", "tamper", ""), wantStatus: http.StatusAccepted, wantAccepted: 1},
		{name: "queue full", body: eventJSON("evt-1", "tamper", ""), reject: true, wantStatus: http.StatusTooManyRequests, wantRejected: 1},
		{name: "invalid", body: eventJSON("", "tamper", ""), wantStatus: http.StatusBadRequest, wantInvalid: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHandler(&fakeQueue{reject: tt.reject}, nil, nil)
			h.now = func() time.Time { return fixedNow }

			req := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			h.Routes().ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body: %q)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if got := h.Accepted(); got != tt.wantAccepted {
				t.Errorf("Accepted = %d, want %d", got, tt.wantAccepted)
			}
			if got := h.Rejected(); got != tt.wantRejected {
				t.Errorf("Rejected = %d, want %d", got, tt.wantRejected)
			}
			if got := h.Invalid(); got != tt.wantInvalid {
				t.Errorf("Invalid = %d, want %d", got, tt.wantInvalid)
			}
		})
	}
}

func benchmarkPost(b *testing.B, path string, body []byte) {
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	h := NewHandler(fakeAcceptQueue{}, nil, nil)
	h.now = func() time.Time { return fixedNow }
	routes := h.Routes()

	b.ReportAllocs()
	for b.Loop() {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			b.Fatalf("status = %d, want %d (body: %q)", rec.Code, http.StatusAccepted, rec.Body.String())
		}
	}
}

func BenchmarkHeartbeat(b *testing.B) {
	benchmarkPost(b, "/v1/heartbeat", []byte(`{"camera_id":"cam-000123","ts":"2026-12-01T09:59:30Z"}`))
}

func BenchmarkEvent(b *testing.B) {
	benchmarkPost(b, "/v1/events", []byte(eventJSON("evt-1", "motion_detected", `"meta":{"zone":"entrance","floor":"2","lens":"wide"}`)))
}

func TestEventGate(t *testing.T) {
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	const heartbeat = `{"camera_id":"cam-1","ts":"2026-12-01T09:59:30Z"}`

	tests := []struct {
		name            string
		accepting       bool
		path            string
		body            string
		wantStatus      int
		wantRetryAfter  string
		wantMsg         string
		wantUnavailable int64
	}{
		{name: "gate closed rejects event", path: "/v1/events", body: eventJSON("evt-1", "tamper", ""), wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "10", wantMsg: "event storage unavailable, retry later", wantUnavailable: 1},
		{name: "gate closed accepts heartbeat", path: "/v1/heartbeat", body: heartbeat, wantStatus: http.StatusAccepted},
		{name: "gate open accepts event", accepting: true, path: "/v1/events", body: eventJSON("evt-1", "tamper", ""), wantStatus: http.StatusAccepted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := &fakeQueue{}
			h := NewHandler(q, nil, fakeGate{accepting: tt.accepting})
			h.now = func() time.Time { return fixedNow }

			req := httptest.NewRequest(http.MethodPost, tt.path, strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			h.Routes().ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body: %q)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if got := rec.Header().Get("Retry-After"); got != tt.wantRetryAfter {
				t.Errorf("Retry-After = %q, want %q", got, tt.wantRetryAfter)
			}
			if tt.wantMsg != "" {
				var got map[string]string
				if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
					t.Fatalf("decode body: %v", err)
				}
				if got["error"] != tt.wantMsg {
					t.Errorf("error = %q, want %q", got["error"], tt.wantMsg)
				}
			}
			if got := h.Unavailable(); got != tt.wantUnavailable {
				t.Errorf("Unavailable = %d, want %d", got, tt.wantUnavailable)
			}
			if tt.wantStatus == http.StatusServiceUnavailable && len(q.jobs) != 0 {
				t.Errorf("queue got %d jobs, want 0", len(q.jobs))
			}
		})
	}
}
