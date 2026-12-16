package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		slog.Error("camsim exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cameras := flag.Int("cameras", 100, "number of simulated cameras")
	interval := flag.Duration("interval", 5*time.Second, "time between heartbeats per camera")
	target := flag.String("target", "http://localhost:8080", "Vigil base URL")
	duration := flag.Duration("duration", 30*time.Second, "how long to run")
	eventRate := flag.Float64("event-rate", 0.05, "chance that a tick also sends an event (0 to 1)")
	eventRetries := flag.Int("event-retries", 5, "retries for a rejected event, resending the same event (0 never retries)")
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
		"event_rate", *eventRate)

	s := NewSim(*target, *cameras, *eventRetries)
	start := time.Now()
	s.Run(ctx, *cameras, *interval, *eventRate)

	elapsed := time.Since(start)
	total := s.accepted.Load() + s.rejected.Load() + s.other.Load() + s.netErrors.Load()
	lat := s.Latencies()

	slog.Info("simulation finished",
		"took", elapsed.Round(time.Millisecond).String(),
		"requests", total,
		"req_per_sec", int(float64(total)/elapsed.Seconds()),
		"accepted", s.accepted.Load(),
		"rejected", s.rejected.Load(),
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
