package main

import (
	"context"
	"testing"
	"time"

	"github.com/man-singh-dev/vigil/internal/ingest"
	"github.com/man-singh-dev/vigil/internal/model"
	"github.com/man-singh-dev/vigil/internal/registry"
)

func TestRegistryProcessor(t *testing.T) {
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cameraTS := fixedNow.Add(-time.Hour)

	tests := []struct {
		name string
		job  ingest.Job
		want string
	}{
		{
			name: "heartbeat",
			job:  ingest.Job{Heartbeat: &model.Heartbeat{CameraID: "cam-1", TS: cameraTS}, ReceivedAt: fixedNow},
			want: "cam-1",
		},
		{
			name: "event",
			job:  ingest.Job{Event: &model.Event{EventID: "evt-1", CameraID: "cam-2", Type: "motion_detected", TS: cameraTS}, ReceivedAt: fixedNow},
			want: "cam-2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := registry.New(4, 30*time.Second)
			p := registryProcessor{reg: reg}

			p.Process(context.Background(), tt.job)

			got, ok := reg.Get(tt.want, fixedNow)
			if !ok {
				t.Fatalf("%s not in registry after Process", tt.want)
			}
			if !got.LastSeen.Equal(fixedNow) {
				t.Errorf("LastSeen = %v, want ReceivedAt %v (not the camera's ts)", got.LastSeen, fixedNow)
			}
			if !got.Online {
				t.Error("Online = false, want true")
			}
		})
	}
}

func TestRegistryProcessorEmptyJob(t *testing.T) {
	reg := registry.New(4, 30*time.Second)
	registryProcessor{reg: reg}.Process(context.Background(), ingest.Job{})

	if got := reg.Len(); got != 0 {
		t.Errorf("Len = %d after empty job, want 0", got)
	}
}
