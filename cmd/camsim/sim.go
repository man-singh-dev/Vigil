package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

const clientTimeout = 5 * time.Second

// defaultRetryBase is the first backoff delay when the server sends no Retry-After.
const defaultRetryBase = 100 * time.Millisecond

// maxBackoff caps the backoff so retries keep coming during a long overload.
const maxBackoff = 2 * time.Second

type outcome int

const (
	outcomeAccepted outcome = iota
	outcomeRejected
	outcomeFailed
	outcomeNetError
)

type Sim struct {
	client *http.Client
	target string

	accepted  atomic.Int64
	rejected  atomic.Int64
	other     atomic.Int64
	netErrors atomic.Int64
	mu        sync.Mutex
	latencies []time.Duration

	maxRetries   int
	retryBase    time.Duration
	events       atomic.Int64
	eventRetries atomic.Int64
	eventsLost   atomic.Int64
}

func NewSim(target string, cameras, maxRetries int) *Sim {
	return &Sim{
		client: &http.Client{
			Timeout:   clientTimeout,
			Transport: &http.Transport{MaxIdleConnsPerHost: cameras},
		},
		target:     target,
		maxRetries: maxRetries,
		retryBase:  defaultRetryBase,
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
		wait := s.sendHeartbeat(model.Heartbeat{CameraID: id, TS: time.Now().UTC()})
		if rand.Float64() < eventRate {
			events++
			s.sendEvent(ctx, model.Event{
				EventID:  fmt.Sprintf("%s-evt-%d", id, events),
				CameraID: id,
				Type:     "motion_detected",
				TS:       time.Now().UTC(),
			})
		}

		if wait > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Sim) sendHeartbeat(hb model.Heartbeat) time.Duration {
	body, err := json.Marshal(hb)
	if err != nil {
		s.netErrors.Add(1)
		return 0
	}
	_, wait := s.post("/v1/heartbeat", body)
	return wait
}

// sendEvent posts ev until it is accepted, retrying 429s and network errors with
// the same bytes so Vigil sees the same event_id and ts every time.
func (s *Sim) sendEvent(ctx context.Context, ev model.Event) {
	s.events.Add(1)
	body, err := json.Marshal(ev)
	if err != nil {
		s.netErrors.Add(1)
		s.eventsLost.Add(1)
		return
	}

	for attempt := 0; ; attempt++ {
		result, wait := s.post("/v1/events", body)
		switch result {
		case outcomeAccepted:
			return
		case outcomeFailed:
			s.eventsLost.Add(1)
			return
		}
		if attempt == s.maxRetries {
			s.eventsLost.Add(1)
			return
		}

		if wait <= 0 {
			wait = backoff(s.retryBase, attempt)
		}
		select {
		case <-ctx.Done():
			s.eventsLost.Add(1)
			return
		case <-time.After(wait):
		}
		s.eventRetries.Add(1)
	}
}

func (s *Sim) post(path string, body []byte) (outcome, time.Duration) {
	start := time.Now()
	resp, err := s.client.Post(s.target+path, "application/json", bytes.NewReader(body))
	if err != nil {
		s.netErrors.Add(1)
		return outcomeNetError, 0
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	s.record(time.Since(start))

	switch resp.StatusCode {
	case http.StatusAccepted:
		s.accepted.Add(1)
		return outcomeAccepted, 0
	case http.StatusTooManyRequests:
		s.rejected.Add(1)
		return outcomeRejected, retryAfter(resp.Header.Get("Retry-After"))
	default:
		s.other.Add(1)
		return outcomeFailed, 0
	}
}

// backoff doubles base for each attempt up to maxBackoff, then adds up to half
// again as jitter so cameras rejected together don't retry together.
func backoff(base time.Duration, attempt int) time.Duration {
	d := base
	for range attempt {
		if d >= maxBackoff/2 {
			d = maxBackoff
			break
		}
		d *= 2
	}
	d = min(d, maxBackoff)
	return d + rand.N(d/2+1)
}

func (s *Sim) record(d time.Duration) {
	s.mu.Lock()
	s.latencies = append(s.latencies, d)
	s.mu.Unlock()
}

func (s *Sim) Latencies() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := slices.Clone(s.latencies)
	slices.Sort(out)
	return out
}
func retryAfter(header string) time.Duration {
	secs, err := strconv.Atoi(header)
	if err != nil || secs < 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}
