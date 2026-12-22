package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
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
	s := NewSim(srv.URL, cameras, 0, "run1")
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	done := make(chan []time.Duration, 1)
	go func() {
		done <- s.Run(ctx, cameras, 20*time.Millisecond, 0, 0.5)
	}()

	var lat []time.Duration
	select {
	case lat = <-done:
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
	if got, want := int64(len(lat)), heartbeats.Load()+events.Load(); got != want {
		t.Errorf("Run returned %d latencies, server saw %d requests", got, want)
	}
	if !slices.IsSorted(lat) {
		t.Error("latencies are not sorted")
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

	s := NewSim(srv.URL, 1, 0, "run1")
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	s.Run(ctx, 1, 10*time.Millisecond, 0, 0)

	if got := requests.Load(); got != 1 {
		t.Errorf("server got %d requests, want 1 (camera must wait Retry-After)", got)
	}
	if got := s.rejected.Load(); got != 1 {
		t.Errorf("rejected = %d, want 1", got)
	}
}

// fakeVigil answers with statuses in order, repeating the last one, and records every body
type fakeVigil struct {
	mu       sync.Mutex
	bodies   [][]byte
	statuses []int
}

func (f *fakeVigil) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.bodies = append(f.bodies, body)
	status := f.statuses[min(len(f.bodies), len(f.statuses))-1]
	f.mu.Unlock()
	w.WriteHeader(status)
}

func (f *fakeVigil) requests() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.bodies)
}

func TestSendEventRetries(t *testing.T) {
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	ev := model.Event{EventID: "cam-1-evt-1", CameraID: "cam-1", Type: "motion_detected", TS: fixedNow}

	tests := []struct {
		name         string
		statuses     []int
		maxRetries   int
		wantRequests int
		wantRetries  int64
		wantLost     int64
		wantUnavail  int64
	}{
		{
			name:         "accepted after two 429s",
			statuses:     []int{http.StatusTooManyRequests, http.StatusTooManyRequests, http.StatusAccepted},
			maxRetries:   5,
			wantRequests: 3,
			wantRetries:  2,
			wantLost:     0,
		},
		{
			name:         "503 is retried like 429",
			statuses:     []int{http.StatusServiceUnavailable, http.StatusAccepted},
			maxRetries:   5,
			wantRequests: 2,
			wantRetries:  1,
			wantLost:     0,
			wantUnavail:  1,
		},
		{
			name:         "always 429 runs out of retries",
			statuses:     []int{http.StatusTooManyRequests},
			maxRetries:   3,
			wantRequests: 4,
			wantRetries:  3,
			wantLost:     1,
		},
		{
			name:         "400 is not retried",
			statuses:     []int{http.StatusBadRequest},
			maxRetries:   5,
			wantRequests: 1,
			wantRetries:  0,
			wantLost:     1,
		},
		{
			name:         "zero retries sends once",
			statuses:     []int{http.StatusTooManyRequests},
			maxRetries:   0,
			wantRequests: 1,
			wantRetries:  0,
			wantLost:     1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeVigil{statuses: tt.statuses}
			srv := httptest.NewServer(f)
			defer srv.Close()

			s := NewSim(srv.URL, 1, tt.maxRetries, "run1")
			s.retryBase = time.Millisecond
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			var lat []time.Duration
			s.sendEvent(ctx, ev, &lat)

			bodies := f.requests()
			if len(bodies) != tt.wantRequests {
				t.Fatalf("server got %d requests, want %d", len(bodies), tt.wantRequests)
			}
			for i, b := range bodies[1:] {
				if !bytes.Equal(b, bodies[0]) {
					t.Errorf("request %d body = %s, want same bytes as the first: %s", i+2, b, bodies[0])
				}
			}
			var got model.Event
			if err := json.Unmarshal(bodies[0], &got); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			if got.EventID != ev.EventID || !got.TS.Equal(fixedNow) {
				t.Errorf("sent event_id %q ts %v, want %q %v", got.EventID, got.TS, ev.EventID, fixedNow)
			}
			if got := s.events.Load(); got != 1 {
				t.Errorf("events = %d, want 1", got)
			}
			if got := s.eventRetries.Load(); got != tt.wantRetries {
				t.Errorf("eventRetries = %d, want %d", got, tt.wantRetries)
			}
			if got := s.eventsLost.Load(); got != tt.wantLost {
				t.Errorf("eventsLost = %d, want %d", got, tt.wantLost)
			}
			if got := s.unavailable.Load(); got != tt.wantUnavail {
				t.Errorf("unavailable = %d, want %d", got, tt.wantUnavail)
			}
		})
	}
}

func TestSendEventStopsOnCancel(t *testing.T) {
	f := &fakeVigil{statuses: []int{http.StatusTooManyRequests}}
	srv := httptest.NewServer(f)
	defer srv.Close()

	s := NewSim(srv.URL, 1, 5, "run1")
	s.retryBase = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	done := make(chan time.Duration, 1)
	go func() {
		var lat []time.Duration
		start := time.Now()
		s.sendEvent(ctx, model.Event{EventID: "evt-1", CameraID: "cam-1", Type: "tamper", TS: time.Now()}, &lat)
		done <- time.Since(start)
	}()

	select {
	case took := <-done:
		if took >= time.Second {
			t.Errorf("sendEvent took %v after cancel, want well under the 10s backoff", took)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("sendEvent did not return after the context ended")
	}
	if got := len(f.requests()); got != 1 {
		t.Errorf("server got %d requests, want 1", got)
	}
	if got := s.eventsLost.Load(); got != 1 {
		t.Errorf("eventsLost = %d, want 1", got)
	}
	if got := s.eventRetries.Load(); got != 0 {
		t.Errorf("eventRetries = %d, want 0", got)
	}
}

func TestSendHeartbeatNoRetry(t *testing.T) {
	f := &fakeVigil{statuses: []int{http.StatusTooManyRequests}}
	srv := httptest.NewServer(f)
	defer srv.Close()

	s := NewSim(srv.URL, 1, 5, "run1")
	var lat []time.Duration
	s.sendHeartbeat(model.Heartbeat{CameraID: "cam-1", TS: time.Now()}, &lat)

	if got := len(f.requests()); got != 1 {
		t.Errorf("server got %d requests, want 1", got)
	}
	if got := s.rejected.Load(); got != 1 {
		t.Errorf("rejected = %d, want 1", got)
	}
	if got := s.eventRetries.Load(); got != 0 {
		t.Errorf("eventRetries = %d, want 0", got)
	}
}

func TestEventIDsContainRunID(t *testing.T) {
	f := &fakeVigil{statuses: []int{http.StatusAccepted}}
	srv := httptest.NewServer(f)
	defer srv.Close()

	s := NewSim(srv.URL, 1, 0, "ab12cd34")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	s.Run(ctx, 1, 10*time.Millisecond, 0, 1)

	var ids []string
	for _, b := range f.requests() {
		var ev model.Event
		if err := json.Unmarshal(b, &ev); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if ev.EventID != "" {
			ids = append(ids, ev.EventID)
		}
	}
	if len(ids) == 0 {
		t.Fatal("no events sent")
	}
	for i, id := range ids {
		if want := fmt.Sprintf("cam-000001-ab12cd34-evt-%d", i+1); id != want {
			t.Errorf("event %d ID = %q, want %q", i+1, id, want)
		}
	}
}
