package store

import (
	"time"

	"github.com/man-singh-dev/vigil/internal/model"
)

type eventDoc struct {
	EventID    string            `bson:"event_id"`
	CameraID   string            `bson:"camera_id"`
	Type       string            `bson:"type"`
	TS         time.Time         `bson:"ts"`
	Meta       map[string]string `bson:"meta,omitempty"`
	ReceivedAt time.Time         `bson:"received_at"`
}

func toDoc(ev model.Event, receivedAt time.Time) eventDoc {
	return eventDoc{
		EventID:    ev.EventID,
		CameraID:   ev.CameraID,
		Type:       ev.Type,
		TS:         ev.TS,
		Meta:       ev.Meta,
		ReceivedAt: receivedAt,
	}
}
