package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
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
		name string
		err  error
		want bool
	}{
		{name: "all duplicates", err: mongo.BulkWriteException{WriteErrors: []mongo.BulkWriteError{dup, dup}}, want: true},
		{name: "wrapped duplicates", err: fmt.Errorf("insert: %w", mongo.BulkWriteException{WriteErrors: []mongo.BulkWriteError{dup}}), want: true},
		{name: "duplicate plus other error", err: mongo.BulkWriteException{WriteErrors: []mongo.BulkWriteError{dup, other}}, want: false},
		{
			name: "duplicates with write concern error",
			err: mongo.BulkWriteException{
				WriteErrors:       []mongo.BulkWriteError{dup},
				WriteConcernError: &mongo.WriteConcernError{Code: 64},
			},
			want: false,
		},
		{name: "no write errors", err: mongo.BulkWriteException{}, want: false},
		{name: "plain error", err: errors.New("connection reset"), want: false},
		{name: "nil", err: nil, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := onlyDuplicates(tt.err); got != tt.want {
				t.Errorf("onlyDuplicates() = %v, want %v", got, tt.want)
			}
		})
	}
}
