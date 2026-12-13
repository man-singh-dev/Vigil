//go:build integration

package store

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestConnectIntegration(t *testing.T) {
	uri := os.Getenv("VIGIL_MONGO_URI")
	if uri == "" {
		t.Skip("VIGIL_MONGO_URI not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s, err := Connect(ctx, uri, "vigil_test")
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := s.client.Ping(ctx, nil); err != nil {
		t.Errorf("Ping after Connect: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Errorf("Close: %v", err)
	}
}
