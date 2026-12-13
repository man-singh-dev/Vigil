package store

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// disconnectTimeout bounds cleanup after a failed ping, when the caller's ctx may already be done.
const disconnectTimeout = 5 * time.Second

// Store holds the MongoDB client and the collections Vigil writes to.
type Store struct {
	client *mongo.Client
	events *mongo.Collection
}

// Connect creates a client for uri and pings the server, so a returned Store is known to be reachable.
func Connect(ctx context.Context, uri, dbName string) (*Store, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("new client: %w", err)
	}

	if err := client.Ping(ctx, nil); err != nil {
		dctx, cancel := context.WithTimeout(context.Background(), disconnectTimeout)
		defer cancel()
		_ = client.Disconnect(dctx)
		return nil, fmt.Errorf("ping mongodb: %w", err)
	}

	return &Store{
		client: client,
		events: client.Database(dbName).Collection("events"),
	}, nil
}

// Close disconnects the client, waiting for in-use connections until ctx is done.
func (s *Store) Close(ctx context.Context) error {
	return s.client.Disconnect(ctx)
}
