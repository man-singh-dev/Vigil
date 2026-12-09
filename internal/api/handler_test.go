package api

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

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

func TestRoutes(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		wantBody   map[string]string // nil = don't check the body
		wantAllow  string            // "" = don't check the Allow header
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

	routes := NewHandler(&fakeQueue{}).Routes()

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
			h := NewHandler(&fakeQueue{queued: tt.queued, capacity: 10})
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
		})
	}
}

func TestHealthzWhileNotReady(t *testing.T) {
	h := NewHandler(&fakeQueue{capacity: 10})
	h.SetNotReady()
	routes := h.Routes()

	for path, want := range map[string]int{
		"/healthz": http.StatusOK,
		"/readyz":  http.StatusServiceUnavailable,
	} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != want {
			t.Errorf("GET %s status = %d, want %d", path, rec.Code, want)
		}
	}
}
