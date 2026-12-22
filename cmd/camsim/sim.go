package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/man-singh-dev/vigil/internal/backoff"
	"github.com/man-singh-dev/vigil/internal/model"
)

const clientTimeout = 5 * time.Second

// dialTimeout is below clientTimeout so a server that never accepts shows up as a dial error
const dialTimeout = 2 * time.Second

// idleConnTimeout closes pooled connections nobody has used for a while so the pool can't hold stale ones
const idleConnTimeout = 90 * time.Second

// defaultRetryBase is the first backoff delay when the server sends no retry after header
const defaultRetryBase = 100 * time.Millisecond

// maxBackoff caps the backoff so retries keep coming during a long overload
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

	accepted    atomic.Int64
	rejected    atomic.Int64
	unavailable atomic.Int64
	other       atomic.Int64
	netErrors   atomic.Int64

	// measureFrom is set by Run before the cameras start; requests that begin earlier are warmup
	measureFrom time.Time
	runID       string

	maxRetries   int
	retryBase    time.Duration
	events       atomic.Int64
	eventRetries atomic.Int64
	eventsLost   atomic.Int64
}

// NewSim returns a Sim whose cameras share one client of at most conns connections, so a large run can't open one connection per camera
func NewSim(target string, conns, maxRetries int, runID string) *Sim {
	dialer := &net.Dialer{Timeout: dialTimeout}
	return &Sim{
		client: &http.Client{
			Timeout: clientTimeout,
			Transport: &http.Transport{
				DialContext:         dialer.DialContext,
				MaxConnsPerHost:     conns,
				MaxIdleConnsPerHost: conns,
				IdleConnTimeout:     idleConnTimeout,
			},
		},
		target:     target,
		runID:      runID,
		maxRetries: maxRetries,
		retryBase:  defaultRetryBase,
	}
}

// Run returns the sorted latencies of requests sent after warmup; each camera keeps its own so no lock is shared on the hot path
func (s *Sim) Run(ctx context.Context, cameras int, interval, warmup time.Duration, eventRate float64) []time.Duration {
	s.measureFrom = time.Now().Add(warmup)

	perCamera := make([][]time.Duration, cameras)
	var wg sync.WaitGroup
	for i := range cameras {
		wg.Add(1)
		go func() {
			defer wg.Done()
			perCamera[i] = s.runCamera(ctx, fmt.Sprintf("cam-%06d", i+1), interval, eventRate)
		}()
	}
	wg.Wait()

	var all []time.Duration
	for _, lat := range perCamera {
		all = append(all, lat...)
	}
	slices.Sort(all)
	return all
}

func (s *Sim) runCamera(ctx context.Context, id string, interval time.Duration, eventRate float64) []time.Duration {
	var lat []time.Duration
	start := time.NewTimer(rand.N(interval))
	defer start.Stop()
	select {
	case <-ctx.Done():
		return lat
	case <-start.C:
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var events int
	for {
		wait := s.sendHeartbeat(model.Heartbeat{CameraID: id, TS: time.Now().UTC()}, &lat)
		if rand.Float64() < eventRate {
			events++
			s.sendEvent(ctx, model.Event{
				EventID:  fmt.Sprintf("%s-%s-evt-%d", id, s.runID, events),
				CameraID: id,
				Type:     "motion_detected",
				TS:       time.Now().UTC(),
			}, &lat)
		}

		if wait > 0 {
			select {
			case <-ctx.Done():
				return lat
			case <-time.After(wait):
			}
		}

		select {
		case <-ctx.Done():
			return lat
		case <-ticker.C:
		}
	}
}

func (s *Sim) sendHeartbeat(hb model.Heartbeat, lat *[]time.Duration) time.Duration {
	body, err := json.Marshal(hb)
	if err != nil {
		s.netErrors.Add(1)
		return 0
	}
	_, wait := s.post("/v1/heartbeat", body, lat)
	return wait
}

// sendEvent retries 429s, 503s and network errors with the same bytes so vigil sees the same event_id and ts every time
func (s *Sim) sendEvent(ctx context.Context, ev model.Event, lat *[]time.Duration) {
	s.events.Add(1)
	body, err := json.Marshal(ev)
	if err != nil {
		s.netErrors.Add(1)
		s.eventsLost.Add(1)
		return
	}

	for attempt := 0; ; attempt++ {
		result, wait := s.post("/v1/events", body, lat)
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
			wait = backoff.Delay(s.retryBase, maxBackoff, attempt)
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

// post appends the latency to lat and counts the outcome only for requests that start after the warmup
func (s *Sim) post(path string, body []byte, lat *[]time.Duration) (outcome, time.Duration) {
	start := time.Now()
	measured := !start.Before(s.measureFrom)
	resp, err := s.client.Post(s.target+path, "application/json", bytes.NewReader(body))
	if err != nil {
		if measured {
			s.netErrors.Add(1)
		}
		return outcomeNetError, 0
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if measured {
		*lat = append(*lat, time.Since(start))
	}

	switch resp.StatusCode {
	case http.StatusAccepted:
		if measured {
			s.accepted.Add(1)
		}
		return outcomeAccepted, 0
	case http.StatusTooManyRequests:
		if measured {
			s.rejected.Add(1)
		}
		return outcomeRejected, retryAfter(resp.Header.Get("Retry-After"))
	case http.StatusServiceUnavailable:
		if measured {
			s.unavailable.Add(1)
		}
		return outcomeRejected, retryAfter(resp.Header.Get("Retry-After"))
	default:
		if measured {
			s.other.Add(1)
		}
		return outcomeFailed, 0
	}
}

func retryAfter(header string) time.Duration {
	secs, err := strconv.Atoi(header)
	if err != nil || secs < 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}
