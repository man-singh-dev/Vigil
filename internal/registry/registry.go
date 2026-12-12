package registry

import (
	"fmt"
	"hash/fnv"
	"sync"
	"time"
)

type CameraState struct {
	CameraID string
	LastSeen time.Time
	Online   bool
}

type camera struct {
	lastSeen      time.Time
	markedOffline bool
}

type shard struct {
	mu      sync.RWMutex
	cameras map[string]camera
}

type Registry struct {
	shards       []shard
	offlineAfter time.Duration
}

func New(shards int, offlineAfter time.Duration) *Registry {
	if shards < 1 {
		panic(fmt.Sprintf("registry: shards must be at least 1, got %d", shards))
	}
	if offlineAfter <= 0 {
		panic(fmt.Sprintf("registry: offlineAfter must be positive, got %s", offlineAfter))
	}
	r := &Registry{shards: make([]shard, shards), offlineAfter: offlineAfter}
	for i := range r.shards {
		r.shards[i].cameras = make(map[string]camera)
	}
	return r
}

func (r *Registry) shardFor(id string) *shard {
	h := fnv.New32a()
	h.Write([]byte(id))
	return &r.shards[h.Sum32()%uint32(len(r.shards))]
}

func (r *Registry) Touch(id string, at time.Time) (backOnline bool) {
	s := r.shardFor(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	c, ok := s.cameras[id]
	if ok && at.Before(c.lastSeen) {
		return false
	}
	s.cameras[id] = camera{lastSeen: at}
	return ok && c.markedOffline
}

func (r *Registry) Get(id string, now time.Time) (CameraState, bool) {
	s := r.shardFor(id)
	s.mu.RLock()
	defer s.mu.RUnlock()

	c, ok := s.cameras[id]
	if !ok {
		return CameraState{}, false
	}
	return r.state(id, c, now), true
}

func (r *Registry) List(online bool, now time.Time) []CameraState {
	var out []CameraState
	for i := range r.shards {
		s := &r.shards[i]
		s.mu.RLock()
		for id, c := range s.cameras {
			if st := r.state(id, c, now); st.Online == online {
				out = append(out, st)
			}
		}
		s.mu.RUnlock()
	}
	return out
}

func (r *Registry) Len() int {
	n := 0
	for i := range r.shards {
		s := &r.shards[i]
		s.mu.RLock()
		n += len(s.cameras)
		s.mu.RUnlock()
	}
	return n
}

func (r *Registry) state(id string, c camera, now time.Time) CameraState {
	return CameraState{
		CameraID: id,
		LastSeen: c.lastSeen,
		Online:   now.Sub(c.lastSeen) <= r.offlineAfter,
	}
}
