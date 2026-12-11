package registry

import (
	"sync"
	"time"
)

type CameraState struct {
	CameraID string
	LastSeen time.Time
	Online   bool
}
type Registry struct {
	mu      sync.RWMutex
	cameras map[string]CameraState
}

func New() *Registry {
	return &Registry{cameras: make(map[string]CameraState)}
}
func (r *Registry) Touch(id string, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()

	c, ok := r.cameras[id]
	if ok && at.Before(c.LastSeen) {
		return
	}
	r.cameras[id] = CameraState{CameraID: id, LastSeen: at, Online: true}
}
func (r *Registry) Get(id string) (CameraState, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	c, ok := r.cameras[id]
	return c, ok
}
func (r *Registry) List(online bool) []CameraState {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var out []CameraState
	for _, c := range r.cameras {
		if c.Online == online {
			out = append(out, c)
		}
	}
	return out
}

func (r *Registry) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.cameras)
}
