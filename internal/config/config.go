package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Addr             string
	Workers          int
	QueueSize        int
	Shards           int
	OfflineAfter     time.Duration
	BatchSize        int
	BatchInterval    time.Duration
	FlushRetries     int
	BreakerThreshold int
	BreakerCooldown  time.Duration
	BufferSize       int
	MongoURI         string
	MongoDB          string
	EventTTL         time.Duration
	PprofAddr        string
}

func Load() (Config, error) {
	var l loader
	cfg := Config{
		Addr:             l.str("VIGIL_ADDR", ":8080"),
		Workers:          l.positiveInt("VIGIL_WORKERS", 64),
		QueueSize:        l.positiveInt("VIGIL_QUEUE_SIZE", 10000),
		Shards:           l.positiveInt("VIGIL_SHARDS", 256),
		OfflineAfter:     l.positiveDuration("VIGIL_OFFLINE_AFTER", 30*time.Second),
		BatchSize:        l.positiveInt("VIGIL_BATCH_SIZE", 500),
		BatchInterval:    l.positiveDuration("VIGIL_BATCH_INTERVAL", 200*time.Millisecond),
		FlushRetries:     l.nonNegativeInt("VIGIL_FLUSH_RETRIES", 3),
		BreakerThreshold: l.positiveInt("VIGIL_BREAKER_THRESHOLD", 3),
		BreakerCooldown:  l.positiveDuration("VIGIL_BREAKER_COOLDOWN", 10*time.Second),
		BufferSize:       l.positiveInt("VIGIL_BUFFER_SIZE", 50000),
		MongoURI:         l.str("VIGIL_MONGO_URI", "mongodb://localhost:27017"),
		MongoDB:          l.str("VIGIL_MONGO_DB", "vigil"),
		EventTTL:         l.positiveDuration("VIGIL_EVENT_TTL", 168*time.Hour),
		PprofAddr:        l.str("VIGIL_PPROF_ADDR", "localhost:6060"),
	}
	if err := errors.Join(l.errs...); err != nil {
		return Config{}, fmt.Errorf("invalid config: %w", err)
	}
	return cfg, nil
}

type loader struct {
	errs []error
}

func lookup(key string) string {
	return strings.TrimSpace(os.Getenv(key))
}

func (l *loader) str(key, def string) string {
	if v := lookup(key); v != "" {
		return v
	}
	return def
}

func (l *loader) positiveInt(key string, def int) int {
	raw := lookup(key)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		l.errs = append(l.errs, fmt.Errorf("%s=%q: must be a positive integer", key, raw))
		return def
	}
	return n
}

func (l *loader) nonNegativeInt(key string, def int) int {
	raw := lookup(key)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		l.errs = append(l.errs, fmt.Errorf("%s=%q: must be 0 or a positive integer", key, raw))
		return def
	}
	return n
}

func (l *loader) positiveDuration(key string, def time.Duration) time.Duration {
	raw := lookup(key)
	if raw == "" {
		return def
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		l.errs = append(l.errs, fmt.Errorf("%s=%q: must be a positive duration like 30s or 200ms", key, raw))
		return def
	}
	return d
}
