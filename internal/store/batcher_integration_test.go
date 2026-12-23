//go:build integration

package store

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestInsertEventsIntegration(t *testing.T) {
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

	if err := s.EnsureIndexes(ctx, time.Hour); err != nil {
		t.Fatalf("EnsureIndexes: %v", err)
	}

	now := time.Now().UTC()
	a := eventDoc{EventID: "evt-1", CameraID: "cam-1", Type: "motion_detected", TS: now, ReceivedAt: now}
	b := eventDoc{EventID: "evt-2", CameraID: "cam-1", Type: "tamper", TS: now, ReceivedAt: now}

	tests := []struct {
		name           string
		docs           []eventDoc
		wantInserted   int
		wantDuplicates int
	}{
		{name: "batch with a duplicate inside", docs: []eventDoc{a, b, a}, wantInserted: 2, wantDuplicates: 1},
		{name: "same batch again", docs: []eventDoc{a, b}, wantInserted: 0, wantDuplicates: 2},
	}

	for _, tt := range tests {
		inserted, duplicates, err := s.InsertEvents(ctx, tt.docs)
		if err != nil {
			t.Fatalf("%s: InsertEvents: %v", tt.name, err)
		}
		if inserted != tt.wantInserted || duplicates != tt.wantDuplicates {
			t.Errorf("%s: inserted = %d, duplicates = %d, want %d and %d", tt.name, inserted, duplicates, tt.wantInserted, tt.wantDuplicates)
		}
		n, err := s.events.CountDocuments(ctx, bson.D{})
		if err != nil {
			t.Fatalf("%s: CountDocuments: %v", tt.name, err)
		}
		if n != 2 {
			t.Errorf("%s: collection has %d documents, want 2", tt.name, n)
		}
	}
}
