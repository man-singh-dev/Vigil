package store

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// EnsureIndexes creates the events indexes, deleting events ttl after they were received.
// It is safe to call on every startup as long as the index definitions have not changed.
func (s *Store) EnsureIndexes(ctx context.Context, ttl time.Duration) error {
	models := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "camera_id", Value: 1}, {Key: "ts", Value: -1}},
			Options: options.Index().SetName("camera_ts"),
		},
		{
			// Unique per camera: event IDs are only generated per camera.
			Keys:    bson.D{{Key: "camera_id", Value: 1}, {Key: "event_id", Value: 1}},
			Options: options.Index().SetName("camera_event_unique").SetUnique(true),
		},
		{
			Keys:    bson.D{{Key: "received_at", Value: 1}},
			Options: options.Index().SetName("received_at_ttl").SetExpireAfterSeconds(int32(ttl.Seconds())),
		},
	}

	if _, err := s.events.Indexes().CreateMany(ctx, models); err != nil {
		return fmt.Errorf("create indexes: %w", err)
	}
	return nil
}
