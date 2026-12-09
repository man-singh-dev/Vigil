package model

import (
	"errors"
	"fmt"
	"time"
)

const (
	MaxIDLen     = 64
	MaxMetaKeys  = 16
	MaxClockSkew = 1 * time.Minute
)

type Heartbeat struct {
	CameraID string    `json:"camera_id"`
	TS       time.Time `json:"ts"`
}

type Event struct {
	EventID  string            `json:"event_id"`
	CameraID string            `json:"camera_id"`
	Type     string            `json:"type"`
	TS       time.Time         `json:"ts"`
	Meta     map[string]string `json:"meta,omitempty"`
}

var allowedEventTypes = map[string]bool{
	"motion_detected": true,
	"person_detected": true,
	"tamper":          true,
	"offline":         true,
}

var (
	ErrMissingCameraID = errors.New("camera_id is required")
	ErrMissingEventID  = errors.New("event_id is required")
	ErrIDTooLong       = fmt.Errorf("id longer than %d characters", MaxIDLen)
	ErrMissingTS       = errors.New("ts is required")
	ErrFutureTS        = errors.New("ts is too far in the future")
	ErrUnknownType     = errors.New("unknown event type")
	ErrTooManyMeta     = fmt.Errorf("meta has more than %d keys", MaxMetaKeys)
)

func (h Heartbeat) Validate(now time.Time) error {
	if err := validateCameraID(h.CameraID); err != nil {
		return err
	}
	return validateTS(h.TS, now)
}

func (e Event) Validate(now time.Time) error {
	if err := validateCameraID(e.CameraID); err != nil {
		return err
	}
	if e.EventID == "" {
		return ErrMissingEventID
	}
	if len(e.EventID) > MaxIDLen {
		return ErrIDTooLong
	}
	if !allowedEventTypes[e.Type] {
		return ErrUnknownType
	}
	if len(e.Meta) > MaxMetaKeys {
		return ErrTooManyMeta
	}
	return validateTS(e.TS, now)
}

func validateCameraID(id string) error {
	if id == "" {
		return ErrMissingCameraID
	}
	if len(id) > MaxIDLen {
		return ErrIDTooLong
	}
	return nil
}

func validateTS(ts, now time.Time) error {
	if ts.IsZero() {
		return ErrMissingTS
	}
	if ts.After(now.Add(MaxClockSkew)) {
		return ErrFutureTS
	}
	return nil
}
