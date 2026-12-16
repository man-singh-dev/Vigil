package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/man-singh-dev/vigil/internal/ingest"
	"github.com/man-singh-dev/vigil/internal/model"
	"github.com/man-singh-dev/vigil/internal/registry"
)

type eventSink interface {
	Add(ev model.Event, receivedAt time.Time) bool
}

type processor struct {
	reg    *registry.Registry
	events eventSink
}

func (p processor) Process(_ context.Context, j ingest.Job) {
	var cameraID string
	switch {
	case j.Heartbeat != nil:
		cameraID = j.Heartbeat.CameraID
	case j.Event != nil:
		cameraID = j.Event.CameraID
	default:
		return
	}

	if p.reg.Touch(cameraID, j.ReceivedAt) {
		slog.Info("camera back online", "camera_id", cameraID)
	}

	if j.Event != nil && !p.events.Add(*j.Event, j.ReceivedAt) {
		slog.Warn("event dropped: batcher closed", "camera_id", j.Event.CameraID, "event_id", j.Event.EventID)
	}
}
