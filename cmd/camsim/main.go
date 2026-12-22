package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// maxRunIDLen keeps event IDs within vigil's 64 character limit
const maxRunIDLen = 32

func main() {
	if err := run(); err != nil {
		slog.Error("camsim exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cameras := flag.Int("cameras", 100, "number of simulated cameras")
	interval := flag.Duration("interval", 5*time.Second, "time between heartbeats per camera")
	target := flag.String("target", "http://127.0.0.1:8080", "Vigil base URL")
	duration := flag.Duration("duration", 30*time.Second, "how long to run")
	eventRate := flag.Float64("event-rate", 0.05, "chance that a tick also sends an event (0 to 1)")
	eventRetries := flag.Int("event-retries", 5, "retries for a rejected event, resending the same event (0 never retries)")
	conns := flag.Int("conns", 256, "connections shared by all cameras")
	warmup := flag.Duration("warmup", 5*time.Second, "time at the start whose requests are sent but not measured")
	runID := flag.String("run-id", fmt.Sprintf("%08x", rand.Uint32()), "part of every event ID; reuse it to resend the same events")
	flag.Parse()

	switch {
	case *cameras < 1:
		return fmt.Errorf("-cameras must be at least 1, got %d", *cameras)
	case *interval <= 0:
		return fmt.Errorf("-interval must be positive, got %s", *interval)
	case *duration <= 0:
		return fmt.Errorf("-duration must be positive, got %s", *duration)
	case *eventRate < 0 || *eventRate > 1:
		return fmt.Errorf("-event-rate must be between 0 and 1, got %g", *eventRate)
	case *eventRetries < 0:
		return fmt.Errorf("-event-retries must be 0 or more, got %d", *eventRetries)
	case *conns < 1:
		return fmt.Errorf("-conns must be at least 1, got %d", *conns)
	case *warmup < 0 || *warmup >= *duration:
		return fmt.Errorf("-warmup must be 0 or more and less than -duration %s, got %s", *duration, *warmup)
	case *runID == "" || len(*runID) > maxRunIDLen:
		return fmt.Errorf("-run-id must be 1 to %d characters, got %q", maxRunIDLen, *runID)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	slog.Info("simulation starting",
		"cameras", *cameras,
		"interval", interval.String(),
		"target", *target,
		"duration", duration.String(),
		"event_rate", *eventRate,
		"conns", *conns,
		"warmup", warmup.String(),
		"run_id", *runID)

	s := NewSim(*target, *conns, *eventRetries, *runID)
	start := time.Now()
	lat := s.Run(ctx, *cameras, *interval, *warmup, *eventRate)

	measured := time.Since(start) - *warmup
	total := s.accepted.Load() + s.rejected.Load() + s.unavailable.Load() + s.other.Load() + s.netErrors.Load()
	var perSec int
	// a ctrl+c during the warmup leaves nothing measured
	if measured > 0 {
		perSec = int(float64(total) / measured.Seconds())
	}

	slog.Info("simulation finished",
		"took", max(measured, 0).Round(time.Millisecond).String(),
		"requests", total,
		"req_per_sec", perSec,
		"accepted", s.accepted.Load(),
		"rejected", s.rejected.Load(),
		"unavailable", s.unavailable.Load(),
		"other", s.other.Load(),
		"net_errors", s.netErrors.Load(),
		"events", s.events.Load(),
		"event_retries", s.eventRetries.Load(),
		"events_lost", s.eventsLost.Load(),
		"p50", percentile(lat, 50).String(),
		"p90", percentile(lat, 90).String(),
		"p99", percentile(lat, 99).String(),
		"max", percentile(lat, 100).String())
	return nil
}
