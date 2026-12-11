package main

import (
	"context"
	"log/slog"

	"github.com/man-singh-dev/vigil/internal/ingest"
	"github.com/man-singh-dev/vigil/internal/registry"
)

type registryProcessor struct {
	reg *registry.Registry
}

func (p registryProcessor) Process(_ context.Context, j ingest.Job) {
	switch {
	case j.Heartbeat != nil:
		p.reg.Touch(j.Heartbeat.CameraID, j.ReceivedAt)
	case j.Event != nil:
		p.reg.Touch(j.Event.CameraID, j.ReceivedAt)
		slog.Info("event", "camera_id", j.Event.CameraID, "event_id", j.Event.EventID, "type", j.Event.Type)
	}
}
