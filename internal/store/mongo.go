package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"
)

// disconnectTimeout bounds cleanup after a failed ping, when the caller's ctx may already be done
const disconnectTimeout = 5 * time.Second

// serverSelectionTimeout is well under flushTimeout so an outage fails each attempt quickly and opens the breaker sooner
const serverSelectionTimeout = 2 * time.Second

const duplicateKeyCode = 11000

// Store holds the mongodb client and the collections vigil writes to
type Store struct {
	client *mongo.Client
	events *mongo.Collection
}

// Connect creates a client for uri and pings the server, so a returned Store is known to be reachable
func Connect(ctx context.Context, uri, dbName string) (*Store, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(serverSelectionTimeout))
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

// Close disconnects the client, waiting for in use connections until ctx is done
func (s *Store) Close(ctx context.Context) error {
	return s.client.Disconnect(ctx)
}

// InsertEvents writes docs in one unordered InsertMany; duplicates count as success because they are already stored, which makes retries safe
func (s *Store) InsertEvents(ctx context.Context, docs []eventDoc) error {
	if len(docs) == 0 {
		return nil
	}
	_, err := s.events.InsertMany(ctx, docs, options.InsertMany().SetOrdered(false))
	if err != nil && !onlyDuplicates(err) {
		return fmt.Errorf("insert events: %w", err)
	}
	return nil
}

func onlyDuplicates(err error) bool {
	var bwe mongo.BulkWriteException
	if !errors.As(err, &bwe) {
		return false
	}
	if bwe.WriteConcernError != nil || len(bwe.WriteErrors) == 0 {
		return false
	}
	for _, we := range bwe.WriteErrors {
		if we.Code != duplicateKeyCode {
			return false
		}
	}
	return true
}

// IsRetryable reports whether err may pass on a retry (network error, timeout, no reachable server); a cancelled context never does because the caller wants to stop
func IsRetryable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if mongo.IsNetworkError(err) || mongo.IsTimeout(err) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var sse topology.ServerSelectionError
	return errors.As(err, &sse)
}
