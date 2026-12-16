package main

import (
	"context"
	"testing"
	"time"

	"github.com/man-singh-dev/vigil/internal/ingest"
	"github.com/man-singh-dev/vigil/internal/model"
	"github.com/man-singh-dev/vigil/internal/registry"
)

type fakeSink struct {
	events     []model.Event
	receivedAt []time.Time
}

func (f *fakeSink) Add(ev model.Event, receivedAt time.Time) bool {
	f.events = append(f.events, ev)
	f.receivedAt = append(f.receivedAt, receivedAt)
	return true
}

func TestProcessor(t *testing.T) {
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cameraTS := fixedNow.Add(-time.Hour)

	tests := []struct {
		name       string
		job        ingest.Job
		want       string
		wantEvents int
	}{
		{
			name: "heartbeat",
			job:  ingest.Job{Heartbeat: &model.Heartbeat{CameraID: "cam-1", TS: cameraTS}, ReceivedAt: fixedNow},
			want: "cam-1",
		},
		{
			name:       "event",
			job:        ingest.Job{Event: &model.Event{EventID: "evt-1", CameraID: "cam-2", Type: "motion_detected", TS: cameraTS}, ReceivedAt: fixedNow},
			want:       "cam-2",
			wantEvents: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := registry.New(4, 30*time.Second)
			sink := &fakeSink{}
			p := processor{reg: reg, events: sink}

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

			if len(sink.events) != tt.wantEvents {
				t.Fatalf("sink got %d events, want %d", len(sink.events), tt.wantEvents)
			}
			if tt.wantEvents > 0 {
				if got := sink.events[0]; got.EventID != tt.job.Event.EventID {
					t.Errorf("sink event_id = %q, want %q", got.EventID, tt.job.Event.EventID)
				}
				if !sink.receivedAt[0].Equal(fixedNow) {
					t.Errorf("sink receivedAt = %v, want %v", sink.receivedAt[0], fixedNow)
				}
			}
		})
	}
}

func TestProcessorEmptyJob(t *testing.T) {
	reg := registry.New(4, 30*time.Second)
	sink := &fakeSink{}
	processor{reg: reg, events: sink}.Process(context.Background(), ingest.Job{})

	if got := reg.Len(); got != 0 {
		t.Errorf("Len = %d after empty job, want 0", got)
	}
	if len(sink.events) != 0 {
		t.Errorf("sink got %d events after empty job, want 0", len(sink.events))
	}
}
