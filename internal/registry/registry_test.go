package registry

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

var fixedNow = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func TestTouchAndGet(t *testing.T) {
	r := New(16)
	r.Touch("cam-1", fixedNow)

	got, ok := r.Get("cam-1")
	if !ok {
		t.Fatal("cam-1 not found after Touch")
	}
	want := CameraState{CameraID: "cam-1", LastSeen: fixedNow, Online: true}
	if got != want {
		t.Errorf("Get = %+v, want %+v", got, want)
	}
}

func TestGetUnknown(t *testing.T) {
	r := New(16)
	if _, ok := r.Get("nope"); ok {
		t.Error("Get on unknown camera returned ok = true")
	}
}

func TestTouchNeverGoesBackwards(t *testing.T) {
	tests := []struct {
		name   string
		second time.Time
		want   time.Time
	}{
		{"newer time moves forward", fixedNow.Add(time.Second), fixedNow.Add(time.Second)},
		{"older time is ignored", fixedNow.Add(-time.Second), fixedNow},
		{"same time is kept", fixedNow, fixedNow},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := New(16)
			r.Touch("cam-1", fixedNow)
			r.Touch("cam-1", tt.second)

			got, _ := r.Get("cam-1")
			if !got.LastSeen.Equal(tt.want) {
				t.Errorf("LastSeen = %v, want %v", got.LastSeen, tt.want)
			}
		})
	}
}

func TestList(t *testing.T) {
	r := New(16)
	r.Touch("cam-1", fixedNow)
	r.Touch("cam-2", fixedNow)

	if got := len(r.List(true)); got != 2 {
		t.Errorf("List(true) has %d cameras, want 2", got)
	}
	if got := len(r.List(false)); got != 0 {
		t.Errorf("List(false) has %d cameras, want 0", got)
	}
}

func TestConcurrentTouch(t *testing.T) {
	r := New(16)
	var wg sync.WaitGroup
	for g := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				id := fmt.Sprintf("cam-%d", i%10)
				r.Touch(id, fixedNow.Add(time.Duration(g*100+i)*time.Millisecond))
				r.Get(id)
				r.List(true)
			}
		}()
	}
	wg.Wait()

	if got := r.Len(); got != 10 {
		t.Errorf("Len = %d, want 10", got)
	}
}

func TestShardForIsStable(t *testing.T) {
	r := New(16)
	for i := range 100 {
		id := fmt.Sprintf("cam-%06d", i)
		if r.shardFor(id) != r.shardFor(id) {
			t.Fatalf("shardFor(%q) returned different shards", id)
		}
	}
}

func TestCamerasSpreadAcrossShards(t *testing.T) {
	r := New(16)
	for i := range 1000 {
		r.Touch(fmt.Sprintf("cam-%06d", i), fixedNow)
	}

	for i := range r.shards {
		if n := len(r.shards[i].cameras); n == 0 {
			t.Errorf("shard %d is empty; cameras are not spread out", i)
		}
	}
	if got := r.Len(); got != 1000 {
		t.Errorf("Len = %d, want 1000", got)
	}
}

func TestNewPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("New(0) did not panic")
		}
	}()
	New(0)
}

func BenchmarkTouchParallel(b *testing.B) {
	ids := make([]string, 10000)
	for i := range ids {
		ids[i] = fmt.Sprintf("cam-%06d", i)
	}

	for _, shards := range []int{1, 16, 256} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			r := New(shards)
			b.RunParallel(func(pb *testing.PB) {
				i := rand.IntN(len(ids))
				for pb.Next() {
					r.Touch(ids[i%len(ids)], fixedNow)
					i++
				}
			})
		})
	}
}
