//go:build integration

package store

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestEnsureIndexesIntegration(t *testing.T) {
	uri := os.Getenv("VIGIL_MONGO_URI")
	if uri == "" {
		t.Skip("VIGIL_MONGO_URI not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("vigil_test_%d", time.Now().UnixNano())
	s, err := Connect(ctx, uri, dbName)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.events.Database().Drop(ctx); err != nil {
			t.Errorf("drop %s: %v", dbName, err)
		}
		s.Close(ctx)
	})

	for i := range 2 {
		if err := s.EnsureIndexes(ctx, time.Hour); err != nil {
			t.Fatalf("EnsureIndexes call %d: %v", i+1, err)
		}
	}

	receivedAt := time.Now().UTC()
	doc := eventDoc{EventID: "evt-1", CameraID: "cam-1", Type: "motion_detected", TS: receivedAt, ReceivedAt: receivedAt}

	if _, err := s.events.InsertOne(ctx, doc); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	_, err = s.events.InsertOne(ctx, doc)
	if !mongo.IsDuplicateKeyError(err) {
		t.Errorf("second insert error = %v, want duplicate key error", err)
	}

	doc.CameraID = "cam-2"
	if _, err := s.events.InsertOne(ctx, doc); err != nil {
		t.Errorf("same event_id from another camera: %v", err)
	}
}
