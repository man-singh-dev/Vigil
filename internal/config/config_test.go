package config

import (
	"strings"
	"testing"
	"time"
)

var allKeys = []string{
	"VIGIL_ADDR", "VIGIL_WORKERS", "VIGIL_QUEUE_SIZE", "VIGIL_SHARDS",
	"VIGIL_OFFLINE_AFTER", "VIGIL_BATCH_SIZE", "VIGIL_BATCH_INTERVAL",
	"VIGIL_FLUSH_RETRIES", "VIGIL_BREAKER_THRESHOLD", "VIGIL_BREAKER_COOLDOWN", "VIGIL_BUFFER_SIZE",
	"VIGIL_MONGO_URI", "VIGIL_MONGO_DB", "VIGIL_EVENT_TTL", "VIGIL_PPROF_ADDR",
}

func defaults() Config {
	return Config{
		Addr:             ":8080",
		Workers:          64,
		QueueSize:        10000,
		Shards:           256,
		OfflineAfter:     30 * time.Second,
		BatchSize:        500,
		BatchInterval:    200 * time.Millisecond,
		FlushRetries:     3,
		BreakerThreshold: 5,
		BreakerCooldown:  10 * time.Second,
		BufferSize:       50000,
		MongoURI:         "mongodb://localhost:27017",
		MongoDB:          "vigil",
		EventTTL:         168 * time.Hour,
		PprofAddr:        "localhost:6060",
	}
}

func TestLoad(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		want    func(c *Config)
		wantErr []string
	}{
		{
			name: "no env vars uses defaults",
		},
		{
			name: "all overrides",
			env: map[string]string{
				"VIGIL_ADDR":              ":9090",
				"VIGIL_WORKERS":           "8",
				"VIGIL_QUEUE_SIZE":        "100",
				"VIGIL_SHARDS":            "16",
				"VIGIL_OFFLINE_AFTER":     "1m",
				"VIGIL_BATCH_SIZE":        "50",
				"VIGIL_BATCH_INTERVAL":    "1s",
				"VIGIL_FLUSH_RETRIES":     "5",
				"VIGIL_BREAKER_THRESHOLD": "2",
				"VIGIL_BREAKER_COOLDOWN":  "3s",
				"VIGIL_BUFFER_SIZE":       "1000",
				"VIGIL_MONGO_URI":         "mongodb://db:27017",
				"VIGIL_MONGO_DB":          "vigil_test",
				"VIGIL_EVENT_TTL":         "24h",
				"VIGIL_PPROF_ADDR":        "localhost:7070",
			},
			want: func(c *Config) {
				*c = Config{
					Addr: ":9090", Workers: 8, QueueSize: 100, Shards: 16,
					OfflineAfter: time.Minute, BatchSize: 50, BatchInterval: time.Second,
					FlushRetries: 5, BreakerThreshold: 2, BreakerCooldown: 3 * time.Second, BufferSize: 1000,
					MongoURI: "mongodb://db:27017", MongoDB: "vigil_test", EventTTL: 24 * time.Hour,
					PprofAddr: "localhost:7070",
				}
			},
		},
		{
			name: "mongo database override",
			env:  map[string]string{"VIGIL_MONGO_DB": "vigil_dev"},
			want: func(c *Config) { c.MongoDB = "vigil_dev" },
		},
		{
			name: "zero flush retries is allowed",
			env:  map[string]string{"VIGIL_FLUSH_RETRIES": "0"},
			want: func(c *Config) { c.FlushRetries = 0 },
		},
		{
			name: "surrounding whitespace is trimmed",
			env:  map[string]string{"VIGIL_WORKERS": " 12 "},
			want: func(c *Config) { c.Workers = 12 },
		},
		{
			name:    "non-number count",
			env:     map[string]string{"VIGIL_WORKERS": "abc"},
			wantErr: []string{`VIGIL_WORKERS="abc"`},
		},
		{
			name:    "zero count",
			env:     map[string]string{"VIGIL_SHARDS": "0"},
			wantErr: []string{`VIGIL_SHARDS="0"`},
		},
		{
			name:    "negative count",
			env:     map[string]string{"VIGIL_QUEUE_SIZE": "-5"},
			wantErr: []string{`VIGIL_QUEUE_SIZE="-5"`},
		},
		{
			name:    "negative flush retries",
			env:     map[string]string{"VIGIL_FLUSH_RETRIES": "-1"},
			wantErr: []string{`VIGIL_FLUSH_RETRIES="-1"`},
		},
		{
			name:    "non-number flush retries",
			env:     map[string]string{"VIGIL_FLUSH_RETRIES": "many"},
			wantErr: []string{`VIGIL_FLUSH_RETRIES="many"`},
		},
		{
			name:    "duration without unit",
			env:     map[string]string{"VIGIL_OFFLINE_AFTER": "30"},
			wantErr: []string{`VIGIL_OFFLINE_AFTER="30"`},
		},
		{
			name:    "zero duration",
			env:     map[string]string{"VIGIL_BATCH_INTERVAL": "0s"},
			wantErr: []string{`VIGIL_BATCH_INTERVAL="0s"`},
		},
		{
			name:    "negative duration",
			env:     map[string]string{"VIGIL_EVENT_TTL": "-1h"},
			wantErr: []string{`VIGIL_EVENT_TTL="-1h"`},
		},
		{
			name: "multiple errors are all reported",
			env: map[string]string{
				"VIGIL_WORKERS":    "lots",
				"VIGIL_BATCH_SIZE": "0",
				"VIGIL_EVENT_TTL":  "forever",
			},
			wantErr: []string{"VIGIL_WORKERS", "VIGIL_BATCH_SIZE", "VIGIL_EVENT_TTL"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, k := range allKeys {
				t.Setenv(k, "")
			}
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			got, err := Load()

			if tt.wantErr != nil {
				if err == nil {
					t.Fatalf("Load() error = nil, want error containing %v", tt.wantErr)
				}
				for _, s := range tt.wantErr {
					if !strings.Contains(err.Error(), s) {
						t.Errorf("error %q does not contain %q", err, s)
					}
				}
				if got != (Config{}) {
					t.Errorf("Load() returned non-zero Config on error: %+v", got)
				}
				return
			}

			if err != nil {
				t.Fatalf("Load() unexpected error: %v", err)
			}
			want := defaults()
			if tt.want != nil {
				tt.want(&want)
			}
			if got != want {
				t.Errorf("Load() =\n %+v\nwant\n %+v", got, want)
			}
		})
	}
}
