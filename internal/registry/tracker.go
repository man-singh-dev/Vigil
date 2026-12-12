package registry

import (
	"context"
	"log/slog"
	"time"
)

func (r *Registry) MarkOffline(now time.Time) []string {
	var offline []string
	for i := range r.shards {
		s := &r.shards[i]
		s.mu.Lock()
		for id, c := range s.cameras {
			if !c.markedOffline && now.Sub(c.lastSeen) > r.offlineAfter {
				c.markedOffline = true
				s.cameras[id] = c
				offline = append(offline, id)
			}
		}
		s.mu.Unlock()
	}
	return offline
}

func (r *Registry) RunOfflineTracker(ctx context.Context, every time.Duration, now func() time.Time) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, id := range r.MarkOffline(now()) {
				slog.Info("camera offline", "camera_id", id)
			}
		}
	}
}
