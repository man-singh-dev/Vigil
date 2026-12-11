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

type shard struct {
	mu      sync.RWMutex
	cameras map[string]CameraState
}

type Registry struct {
	shards []shard
}

func New(shards int) *Registry {
	if shards < 1 {
		panic(fmt.Sprintf("registry: shards must be at least 1, got %d", shards))
	}
	r := &Registry{shards: make([]shard, shards)}
	for i := range r.shards {
		r.shards[i].cameras = make(map[string]CameraState)
	}
	return r
}

func (r *Registry) shardFor(id string) *shard {
	h := fnv.New32a()
	h.Write([]byte(id))
	return &r.shards[h.Sum32()%uint32(len(r.shards))]
}

func (r *Registry) Touch(id string, at time.Time) {
	s := r.shardFor(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	c, ok := s.cameras[id]
	if ok && at.Before(c.LastSeen) {
		return
	}
	s.cameras[id] = CameraState{CameraID: id, LastSeen: at, Online: true}
}

func (r *Registry) Get(id string) (CameraState, bool) {
	s := r.shardFor(id)
	s.mu.RLock()
	defer s.mu.RUnlock()

	c, ok := s.cameras[id]
	return c, ok
}

func (r *Registry) List(online bool) []CameraState {
	var out []CameraState
	for i := range r.shards {
		s := &r.shards[i]
		s.mu.RLock()
		for _, c := range s.cameras {
			if c.Online == online {
				out = append(out, c)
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
