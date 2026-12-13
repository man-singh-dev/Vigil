package store

import (
	"reflect"
	"testing"
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

func TestToDoc(t *testing.T) {
	fixedNow := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cameraTS := fixedNow.Add(-time.Hour)

	tests := []struct {
		name string
		ev   model.Event
		want eventDoc
	}{
		{
			name: "all fields",
			ev: model.Event{
				EventID: "evt-1", CameraID: "cam-1", Type: "motion_detected",
				TS: cameraTS, Meta: map[string]string{"zone": "door"},
			},
			want: eventDoc{
				EventID: "evt-1", CameraID: "cam-1", Type: "motion_detected",
				TS: cameraTS, Meta: map[string]string{"zone": "door"}, ReceivedAt: fixedNow,
			},
		},
		{
			name: "no meta",
			ev:   model.Event{EventID: "evt-2", CameraID: "cam-2", Type: "tamper", TS: cameraTS},
			want: eventDoc{EventID: "evt-2", CameraID: "cam-2", Type: "tamper", TS: cameraTS, ReceivedAt: fixedNow},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := toDoc(tt.ev, fixedNow)

			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("toDoc() =\n %+v\nwant\n %+v", got, tt.want)
			}
			if !got.TS.Equal(cameraTS) {
				t.Errorf("TS = %v, want camera ts %v", got.TS, cameraTS)
			}
			if !got.ReceivedAt.Equal(fixedNow) {
				t.Errorf("ReceivedAt = %v, want %v", got.ReceivedAt, fixedNow)
			}
			if tt.ev.Meta == nil && got.Meta != nil {
				t.Errorf("Meta = %v, want nil", got.Meta)
			}
		})
	}
}
