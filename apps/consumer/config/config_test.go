package config

import (
	"strings"
	"testing"
	"time"
)

func lookupFrom(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, exists := values[key]
		return value, exists
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := load(lookupFrom(nil))
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}

	if cfg.Transport != "cloudflare" {
		t.Errorf("transport = %q, want cloudflare", cfg.Transport)
	}

	if cfg.WorkerCount != 10 {
		t.Errorf("worker count = %d, want 10", cfg.WorkerCount)
	}

	if cfg.BatchSize != 10 {
		t.Errorf("batch size = %d, want 10", cfg.BatchSize)
	}

	if cfg.ClaimLease != 30*time.Second {
		t.Errorf("claim lease = %s, want 30s", cfg.ClaimLease)
	}

	if cfg.ProcessingDelay != 500*time.Millisecond {
		t.Errorf("processing delay = %s, want 500ms", cfg.ProcessingDelay)
	}

	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTP address = %q, want :8080", cfg.HTTPAddr)
	}
}

func TestLoadOverrides(t *testing.T) {
	values := map[string]string{
		"TRANSPORT":            "KAFKA",
		"WORKER_COUNT":         "20",
		"BATCH_SIZE":           "50",
		"CLAIM_LEASE":          "45s",
		"VISIBILITY_TIMEOUT":   "60s",
		"RETRY_DELAY":          "2s",
		"DEFERRED_RETRY_DELAY": "7s",
		"HTTP_ADDR":            ":9090",
		"STARTUP_TIMEOUT":      "15s",
		"SHUTDOWN_TIMEOUT":     "20s",
		"PROCESSING_DELAY":     "100ms",
	}

	cfg, err := load(lookupFrom(values))
	if err != nil {
		t.Fatalf("load overrides: %v", err)
	}

	if cfg.Transport != "kafka" {
		t.Errorf("transport = %q, want kafka", cfg.Transport)
	}

	if cfg.WorkerCount != 20 {
		t.Errorf("worker count = %d, want 20", cfg.WorkerCount)
	}

	if cfg.BatchSize != 50 {
		t.Errorf("batch size = %d, want 50", cfg.BatchSize)
	}

	if cfg.VisibilityTimeout != 60*time.Second {
		t.Errorf("visibility timeout = %s, want 60s", cfg.VisibilityTimeout)
	}

	if cfg.ProcessingDelay != 100*time.Millisecond {
		t.Errorf("processing delay = %s, want 100ms", cfg.ProcessingDelay)
	}

	if cfg.HTTPAddr != ":9090" {
		t.Errorf("HTTP address = %q, want :9090", cfg.HTTPAddr)
	}
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name   string
		values map[string]string
		want   string
	}{
		{
			name:   "invalid worker count",
			values: map[string]string{"WORKER_COUNT": "abc"},
			want:   "parse WORKER_COUNT",
		},
		{
			name:   "zero workers",
			values: map[string]string{"WORKER_COUNT": "0"},
			want:   "WORKER_COUNT",
		},
		{
			name:   "negative batch size",
			values: map[string]string{"BATCH_SIZE": "-1"},
			want:   "BATCH_SIZE",
		},
		{
			name:   "invalid claim lease",
			values: map[string]string{"CLAIM_LEASE": "later"},
			want:   "parse CLAIM_LEASE",
		},
		{
			name:   "negative processing delay",
			values: map[string]string{"PROCESSING_DELAY": "-1s"},
			want:   "PROCESSING_DELAY",
		},
		{
			name:   "unsupported transport",
			values: map[string]string{"TRANSPORT": "rabbitmq"},
			want:   "unsupported TRANSPORT",
		},
		{
			name:   "empty HTTP address",
			values: map[string]string{"HTTP_ADDR": ""},
			want:   "HTTP_ADDR",
		},
		{
			name:   "zero visibility timeout",
			values: map[string]string{"VISIBILITY_TIMEOUT": "0s"},
			want:   "VISIBILITY_TIMEOUT",
		},
		{
			name:   "sub-millisecond visibility timeout",
			values: map[string]string{"VISIBILITY_TIMEOUT": "500µs"},
			want:   "VISIBILITY_TIMEOUT",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := load(lookupFrom(tt.values))
			if err == nil {
				t.Fatal("expected configuration error")
			}

			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %q, want it to contain %q", err, tt.want)
			}
		})
	}
}
