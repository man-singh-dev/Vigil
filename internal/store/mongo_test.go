package store

import (
	"context"
	"strings"
	"testing"
	"time"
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
