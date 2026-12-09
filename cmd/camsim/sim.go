package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

const clientTimeout = 5 * time.Second

type Sim struct {
	client *http.Client
	target string

	accepted  atomic.Int64
	rejected  atomic.Int64
	other     atomic.Int64
	netErrors atomic.Int64
}

func NewSim(target string, cameras int) *Sim {
	return &Sim{
		client: &http.Client{
			Timeout:   clientTimeout,
			Transport: &http.Transport{MaxIdleConnsPerHost: cameras},
		},
		target: target,
	}
}

func (s *Sim) Run(ctx context.Context, cameras int, interval time.Duration, eventRate float64) {
	var wg sync.WaitGroup
	for i := 1; i <= cameras; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.runCamera(ctx, fmt.Sprintf("cam-%06d", i), interval, eventRate)
		}()
	}
	wg.Wait()
}

func (s *Sim) runCamera(ctx context.Context, id string, interval time.Duration, eventRate float64) {
	start := time.NewTimer(rand.N(interval))
	defer start.Stop()
	select {
	case <-ctx.Done():
		return
	case <-start.C:
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var events int
	for {
		s.send("/v1/heartbeat", model.Heartbeat{CameraID: id, TS: time.Now().UTC()})
		if rand.Float64() < eventRate {
			events++
			s.send("/v1/events", model.Event{
				EventID:  fmt.Sprintf("%s-evt-%d", id, events),
				CameraID: id,
				Type:     "motion_detected",
				TS:       time.Now().UTC(),
			})
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Sim) send(path string, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		s.netErrors.Add(1)
		return
	}
	resp, err := s.client.Post(s.target+path, "application/json", bytes.NewReader(body))
	if err != nil {
		s.netErrors.Add(1)
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusAccepted:
		s.accepted.Add(1)
	case http.StatusTooManyRequests:
		s.rejected.Add(1)
	default:
		s.other.Add(1)
	}
}
