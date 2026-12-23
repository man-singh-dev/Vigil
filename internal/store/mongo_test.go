package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"
)

func TestConnectErrors(t *testing.T) {
	tests := []struct {
		name    string
		uri     string
		timeout time.Duration
		wantMsg string
	}{
		{name: "invalid uri", uri: "not-a-uri", timeout: 5 * time.Second, wantMsg: "new client"},
		{name: "unreachable server", uri: "mongodb://127.0.0.1:1", timeout: 500 * time.Millisecond, wantMsg: "ping mongodb"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), tt.timeout)
			defer cancel()

			start := time.Now()
			s, err := Connect(ctx, tt.uri, "vigil_test")
			took := time.Since(start)

			if err == nil {
				s.Close(context.Background())
				t.Fatal("Connect() error = nil, want error")
			}
			if tt.wantMsg != "" && !strings.Contains(err.Error(), tt.wantMsg) {
				t.Errorf("error %q does not contain %q", err, tt.wantMsg)
			}
			if took >= 5*time.Second {
				t.Errorf("Connect took %v, want well under 5s", took)
			}
		})
	}
}

func TestOnlyDuplicates(t *testing.T) {
	dup := mongo.BulkWriteError{WriteError: mongo.WriteError{Index: 0, Code: duplicateKeyCode}}
	other := mongo.BulkWriteError{WriteError: mongo.WriteError{Index: 1, Code: 121}}

	tests := []struct {
		name      string
		err       error
		wantCount int
		wantOK    bool
	}{
		{name: "all duplicates", err: mongo.BulkWriteException{WriteErrors: []mongo.BulkWriteError{dup, dup}}, wantCount: 2, wantOK: true},
		{name: "wrapped duplicates", err: fmt.Errorf("insert: %w", mongo.BulkWriteException{WriteErrors: []mongo.BulkWriteError{dup}}), wantCount: 1, wantOK: true},
		{name: "duplicate plus other error", err: mongo.BulkWriteException{WriteErrors: []mongo.BulkWriteError{dup, other}}, wantOK: false},
		{
			name: "duplicates with write concern error",
			err: mongo.BulkWriteException{
				WriteErrors:       []mongo.BulkWriteError{dup},
				WriteConcernError: &mongo.WriteConcernError{Code: 64},
			},
			wantOK: false,
		},
		{name: "no write errors", err: mongo.BulkWriteException{}, wantOK: false},
		{name: "plain error", err: errors.New("connection reset"), wantOK: false},
		{name: "nil", err: nil, wantOK: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			count, ok := onlyDuplicates(tt.err)
			if count != tt.wantCount || ok != tt.wantOK {
				t.Errorf("onlyDuplicates() = %d, %v, want %d, %v", count, ok, tt.wantCount, tt.wantOK)
			}
		})
	}
}

func TestIsRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "deadline exceeded", err: context.DeadlineExceeded, want: true},
		{name: "wrapped deadline exceeded", err: fmt.Errorf("insert events: %w", context.DeadlineExceeded), want: true},
		{name: "network error", err: mongo.CommandError{Labels: []string{"NetworkError"}}, want: true},
		{name: "server selection", err: topology.ServerSelectionError{Wrapped: errors.New("no reachable servers")}, want: true},
		{name: "canceled", err: context.Canceled, want: false},
		{name: "wrapped canceled", err: fmt.Errorf("insert events: %w", context.Canceled), want: false},
		{name: "server selection canceled", err: topology.ServerSelectionError{Wrapped: context.Canceled}, want: false},
		{name: "document validation", err: mongo.WriteException{WriteErrors: []mongo.WriteError{{Code: 121}}}, want: false},
		{name: "plain error", err: errors.New("boom"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsRetryable(tt.err); got != tt.want {
				t.Errorf("IsRetryable(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
