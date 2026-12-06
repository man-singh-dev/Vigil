package model

import (
	"errors"
	"strings"
	"testing"
	"time"
)


var now = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func TestHeartbeatValidate(t *testing.T) {
	tests := []struct {
		name string
		hb   Heartbeat
		want error
	}{
		{"valid", Heartbeat{CameraID: "cam-1", TS: now}, nil},
		{"missing camera", Heartbeat{TS: now}, ErrMissingCameraID},
		{"camera id too long", Heartbeat{CameraID: strings.Repeat("a", MaxIDLen+1), TS: now}, ErrIDTooLong},
		{"missing ts", Heartbeat{CameraID: "cam-1"}, ErrMissingTS},
		{"small clock skew ok", Heartbeat{CameraID: "cam-1", TS: now.Add(30 * time.Second)}, nil},
		{"ts too far ahead", Heartbeat{CameraID: "cam-1", TS: now.Add(time.Hour)}, ErrFutureTS},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.hb.Validate(now)
			if !errors.Is(got, tc.want) {
				t.Fatalf("got %v,want %v", got, tc.want)
			}
		})
	}
}

func TestEventValidate(t *testing.T) {
	valid := Event{EventID: "evt-1", CameraID: "cam-1", Type: "motion_detected", TS: now}

	tooMuchMeta := valid
	tooMuchMeta.Meta = map[string]string{}
	for i := 0; i <= MaxMetaKeys; i++ {
		tooMuchMeta.Meta[strings.Repeat("k", i+1)] = "v"
	}

	noEventID := valid
	noEventID.EventID = ""

	badType := valid
	badType.Type = "explosion"

	tests := []struct {
		name string
		ev   Event
		want error
	}{
		{"valid", valid, nil},
		{"missing event id", noEventID, ErrMissingEventID},
		{"unknown type", badType, ErrUnknownType},
		{"too much meta", tooMuchMeta, ErrTooManyMeta},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.ev.Validate(now); !errors.Is(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
