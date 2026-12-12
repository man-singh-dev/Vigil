package registry

import (
	"context"
	"slices"
	"testing"
	"time"
)

func TestMarkOfflineReportsEachCameraOnce(t *testing.T) {
	r := New(4, offlineAfter)
	r.Touch("quiet", fixedNow.Add(-time.Hour))
	r.Touch("alive", fixedNow)

	if got := r.MarkOffline(fixedNow); !slices.Equal(got, []string{"quiet"}) {
		t.Errorf("first MarkOffline = %v, want [quiet]", got)
	}
	if got := r.MarkOffline(fixedNow); len(got) != 0 {
		t.Errorf("second MarkOffline = %v, want none (already reported)", got)
	}
}

func TestMarkOfflineBoundary(t *testing.T) {
	tests := []struct {
		name        string
		lastSeenAgo time.Duration
		wantMarked  bool
	}{
		{"exactly at the limit", offlineAfter, false},
		{"just past the limit", offlineAfter + time.Millisecond, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := New(4, offlineAfter)
			r.Touch("cam-1", fixedNow.Add(-tt.lastSeenAgo))

			got := len(r.MarkOffline(fixedNow)) == 1
			if got != tt.wantMarked {
				t.Errorf("marked offline = %v, want %v", got, tt.wantMarked)
			}
		})
	}
}

func TestTouchReportsBackOnline(t *testing.T) {
	r := New(4, offlineAfter)

	if r.Touch("cam-1", fixedNow.Add(-time.Hour)) {
		t.Error("first Touch reported back online, want false")
	}
	r.MarkOffline(fixedNow)

	if !r.Touch("cam-1", fixedNow) {
		t.Error("Touch after going offline reported false, want back online")
	}
	if r.Touch("cam-1", fixedNow.Add(time.Second)) {
		t.Error("second Touch reported back online again, want false")
	}
}

func TestBackOnlineCanGoOfflineAgain(t *testing.T) {
	r := New(4, offlineAfter)
	r.Touch("cam-1", fixedNow.Add(-time.Hour))
	r.MarkOffline(fixedNow)
	r.Touch("cam-1", fixedNow)

	later := fixedNow.Add(time.Hour)
	if got := r.MarkOffline(later); !slices.Equal(got, []string{"cam-1"}) {
		t.Errorf("MarkOffline after second silence = %v, want [cam-1]", got)
	}
}

func markedOffline(r *Registry, id string) bool {
	s := r.shardFor(id)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cameras[id].markedOffline
}

func TestRunOfflineTrackerStopsOnCancel(t *testing.T) {
	r := New(4, offlineAfter)
	r.Touch("cam-1", fixedNow.Add(-time.Hour))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.RunOfflineTracker(ctx, 5*time.Millisecond, func() time.Time { return fixedNow })
		close(done)
	}()

	deadline := time.After(5 * time.Second)
	for !markedOffline(r, "cam-1") {
		select {
		case <-deadline:
			t.Fatal("tracker never marked cam-1 offline")
		case <-time.After(5 * time.Millisecond):
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RunOfflineTracker did not return after cancel")
	}
}
