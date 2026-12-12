package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

func TestSimRun(t *testing.T) {
	var (
		heartbeats atomic.Int64
		events     atomic.Int64
		mu         sync.Mutex
		cameraIDs  = map[string]bool{}
		eventIDs   = map[string]bool{}
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()

		switch r.URL.Path {
		case "/v1/heartbeat":
			var hb model.Heartbeat
			if err := dec.Decode(&hb); err != nil {
				t.Errorf("decode heartbeat: %v", err)
			}
			mu.Lock()
			cameraIDs[hb.CameraID] = true
			mu.Unlock()
			heartbeats.Add(1)
			w.WriteHeader(http.StatusAccepted)
		case "/v1/events":
			var ev model.Event
			if err := dec.Decode(&ev); err != nil {
				t.Errorf("decode event: %v", err)
			}
			if ev.Type != "motion_detected" {
				t.Errorf("event type = %q, want motion_detected", ev.Type)
			}
			mu.Lock()
			if eventIDs[ev.EventID] {
				t.Errorf("duplicate event_id %q", ev.EventID)
			}
			eventIDs[ev.EventID] = true
			mu.Unlock()
			events.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	const cameras = 5
	s := NewSim(srv.URL, cameras)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() {
		s.Run(ctx, cameras, 20*time.Millisecond, 0.5)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the context ended")
	}
	if ctx.Err() == nil {
		t.Fatal("Run returned before the context ended")
	}

	mu.Lock()
	for i := 1; i <= cameras; i++ {
		if id := fmt.Sprintf("cam-%06d", i); !cameraIDs[id] {
			t.Errorf("no heartbeat from %s", id)
		}
	}
	mu.Unlock()
	if got, want := s.accepted.Load(), heartbeats.Load(); got != want {
		t.Errorf("accepted = %d, server saw %d heartbeats", got, want)
	}
	if got, want := s.rejected.Load(), events.Load(); got != want {
		t.Errorf("rejected = %d, server saw %d events", got, want)
	}
	if events.Load() == 0 {
		t.Error("server saw no events")
	}
	if got := s.other.Load(); got != 0 {
		t.Errorf("other = %d, want 0", got)
	}
	if got := s.netErrors.Load(); got != 0 {
		t.Errorf("netErrors = %d, want 0", got)
	}
}

func TestRetryAfter(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	s := NewSim(srv.URL, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	s.Run(ctx, 1, 10*time.Millisecond, 0)

	if got := requests.Load(); got != 1 {
		t.Errorf("server got %d requests, want 1 (camera must wait Retry-After)", got)
	}
	if got := s.rejected.Load(); got != 1 {
		t.Errorf("rejected = %d, want 1", got)
	}
}
