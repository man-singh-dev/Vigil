package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/man-singh-dev/vigil/internal/registry"
)

func newCamerasHandler(t *testing.T) (*Handler, time.Time) {
	t.Helper()
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	reg := registry.New(4, 30*time.Second)
	reg.Touch("cam-b", fixedNow)
	reg.Touch("cam-a", fixedNow.Add(-5*time.Second))
	reg.Touch("cam-c", fixedNow.Add(-time.Hour))

	h := NewHandler(&fakeQueue{}, reg, nil)
	h.now = func() time.Time { return fixedNow }
	return h, fixedNow
}

func TestGetCamera(t *testing.T) {
	h, fixedNow := newCamerasHandler(t)

	tests := []struct {
		name       string
		path       string
		wantStatus int
		wantOnline bool
		wantSeen   time.Time
	}{
		{"online camera", "/v1/cameras/cam-b", http.StatusOK, true, fixedNow},
		{"offline camera", "/v1/cameras/cam-c", http.StatusOK, false, fixedNow.Add(-time.Hour)},
		{"unknown camera", "/v1/cameras/nope", http.StatusNotFound, false, time.Time{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, tt.path, nil)
			h.Routes().ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantStatus, rec.Body)
			}
			if tt.wantStatus != http.StatusOK {
				return
			}

			var got cameraResponse
			if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			if got.Online != tt.wantOnline {
				t.Errorf("online = %v, want %v", got.Online, tt.wantOnline)
			}
			if !got.LastSeen.Equal(tt.wantSeen) {
				t.Errorf("last_seen = %v, want %v", got.LastSeen, tt.wantSeen)
			}
		})
	}
}

func TestListCameras(t *testing.T) {
	h, _ := newCamerasHandler(t)

	tests := []struct {
		name       string
		query      string
		wantStatus int
		wantIDs    []string
		wantTotal  int
		wantMsg    string
	}{
		{"all cameras, sorted by ID", "", http.StatusOK, []string{"cam-a", "cam-b", "cam-c"}, 3, ""},
		{"online only", "?status=online", http.StatusOK, []string{"cam-a", "cam-b"}, 2, ""},
		{"offline only", "?status=offline", http.StatusOK, []string{"cam-c"}, 1, ""},
		{"limit", "?limit=2", http.StatusOK, []string{"cam-a", "cam-b"}, 3, ""},
		{"status and limit", "?status=online&limit=1", http.StatusOK, []string{"cam-a"}, 2, ""},
		{"unknown status", "?status=sleeping", http.StatusBadRequest, nil, 0, "status must be"},
		{"limit zero", "?limit=0", http.StatusBadRequest, nil, 0, "limit must be"},
		{"limit not a number", "?limit=lots", http.StatusBadRequest, nil, 0, "limit must be"},
		{"limit too large", "?limit=1001", http.StatusBadRequest, nil, 0, "limit must be"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/v1/cameras"+tt.query, nil)
			h.Routes().ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantStatus, rec.Body)
			}
			if tt.wantMsg != "" {
				if !strings.Contains(rec.Body.String(), tt.wantMsg) {
					t.Errorf("body = %s, want it to contain %q", rec.Body, tt.wantMsg)
				}
				return
			}

			var got cameraListResponse
			if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			var ids []string
			for _, c := range got.Cameras {
				ids = append(ids, c.CameraID)
			}
			if !slices.Equal(ids, tt.wantIDs) {
				t.Errorf("cameras = %v, want %v", ids, tt.wantIDs)
			}
			if got.Count != len(tt.wantIDs) {
				t.Errorf("count = %d, want %d", got.Count, len(tt.wantIDs))
			}
			if got.Total != tt.wantTotal {
				t.Errorf("total = %d, want %d", got.Total, tt.wantTotal)
			}
		})
	}
}

func TestListCamerasEmpty(t *testing.T) {
	h := NewHandler(&fakeQueue{}, registry.New(4, 30*time.Second), nil)

	rec := httptest.NewRecorder()
	h.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/cameras", nil))

	if got := strings.TrimSpace(rec.Body.String()); got != `{"cameras":[],"count":0,"total":0}` {
		t.Errorf("body = %s, want an empty list, not null", got)
	}
}
