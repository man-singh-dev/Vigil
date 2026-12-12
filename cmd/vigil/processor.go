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
	var cameraID string
	switch {
	case j.Heartbeat != nil:
		cameraID = j.Heartbeat.CameraID
	case j.Event != nil:
		cameraID = j.Event.CameraID
		slog.Info("event", "camera_id", j.Event.CameraID, "event_id", j.Event.EventID, "type", j.Event.Type)
	default:
		return
	}

	if p.reg.Touch(cameraID, j.ReceivedAt) {
		slog.Info("camera back online", "camera_id", cameraID)
	}
}
