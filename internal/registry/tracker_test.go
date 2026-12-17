package registry

import (
	"context"
	"slices"
	"testing"
	"time"
)

func TestMarkOffline(t *testing.T) {
	tests := []struct {
		name        string
		lastSeenAgo time.Duration
		want        []string
	}{
		{name: "seen just now", lastSeenAgo: 0},
		{name: "exactly at the limit", lastSeenAgo: offlineAfter},
		{name: "just past the limit", lastSeenAgo: offlineAfter + time.Millisecond, want: []string{"cam-1"}},
		{name: "quiet for an hour", lastSeenAgo: time.Hour, want: []string{"cam-1"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := New(4, offlineAfter)
			r.Touch("cam-1", fixedNow.Add(-tt.lastSeenAgo))

			if got := r.MarkOffline(fixedNow); !slices.Equal(got, tt.want) {
				t.Errorf("first MarkOffline = %v, want %v", got, tt.want)
			}
			if got := r.MarkOffline(fixedNow); len(got) != 0 {
				t.Errorf("second MarkOffline = %v, want none (already reported)", got)
			}
		})
	}
}

func TestBackOnline(t *testing.T) {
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
