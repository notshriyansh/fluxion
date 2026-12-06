package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Transport          string
	WorkerCount        int
	BatchSize          int
	ClaimLease         time.Duration
	VisibilityTimeout  time.Duration
	RetryDelay         time.Duration
	DeferredRetryDelay time.Duration
	HTTPAddr           string
	StartupTimeout     time.Duration
	ShutdownTimeout    time.Duration
	ProcessingDelay    time.Duration
}

func Load() (Config, error) {
	return load(os.LookupEnv)
}

func load(lookup func(string) (string, bool)) (Config, error) {
	cfg := Config{
		Transport:          "cloudflare",
		WorkerCount:        10,
		BatchSize:          10,
		ClaimLease:         30 * time.Second,
		VisibilityTimeout:  30 * time.Second,
		RetryDelay:         time.Second,
		DeferredRetryDelay: 5 * time.Second,
		HTTPAddr:           ":8080",
		StartupTimeout:     10 * time.Second,
		ShutdownTimeout:    10 * time.Second,
		ProcessingDelay:    500 * time.Millisecond,
	}

	var err error

	if cfg.Transport, err = stringValue(lookup, "TRANSPORT", cfg.Transport); err != nil {
		return Config{}, err
	}
	cfg.Transport = strings.ToLower(strings.TrimSpace(cfg.Transport))

	if cfg.WorkerCount, err = intValue(lookup, "WORKER_COUNT", cfg.WorkerCount); err != nil {
		return Config{}, err
	}

	if cfg.BatchSize, err = intValue(lookup, "BATCH_SIZE", cfg.BatchSize); err != nil {
		return Config{}, err
	}

	if cfg.ClaimLease, err = durationValue(lookup, "CLAIM_LEASE", cfg.ClaimLease); err != nil {
		return Config{}, err
	}

	if cfg.VisibilityTimeout, err = durationValue(lookup, "VISIBILITY_TIMEOUT", cfg.VisibilityTimeout); err != nil {
		return Config{}, err
	}

	if cfg.RetryDelay, err = durationValue(lookup, "RETRY_DELAY", cfg.RetryDelay); err != nil {
		return Config{}, err
	}

	if cfg.DeferredRetryDelay, err = durationValue(lookup, "DEFERRED_RETRY_DELAY", cfg.DeferredRetryDelay); err != nil {
		return Config{}, err
	}

	if cfg.HTTPAddr, err = stringValue(lookup, "HTTP_ADDR", cfg.HTTPAddr); err != nil {
		return Config{}, err
	}

	if cfg.StartupTimeout, err = durationValue(lookup, "STARTUP_TIMEOUT", cfg.StartupTimeout); err != nil {
		return Config{}, err
	}

	if cfg.ShutdownTimeout, err = durationValue(lookup, "SHUTDOWN_TIMEOUT", cfg.ShutdownTimeout); err != nil {
		return Config{}, err
	}

	if cfg.ProcessingDelay, err = durationValue(lookup, "PROCESSING_DELAY", cfg.ProcessingDelay); err != nil {
		return Config{}, err
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func (c Config) Validate() error {
	switch c.Transport {
	case "cloudflare", "kafka":
	default:
		return fmt.Errorf("unsupported TRANSPORT %q: expected cloudflare or kafka", c.Transport)
	}

	if c.WorkerCount <= 0 {
		return fmt.Errorf("WORKER_COUNT must be greater than zero")
	}

	if c.BatchSize <= 0 {
		return fmt.Errorf("BATCH_SIZE must be greater than zero")
	}

	if c.HTTPAddr == "" {
		return fmt.Errorf("HTTP_ADDR must not be empty")
	}

	durations := []struct {
		name  string
		value time.Duration
	}{
		{"CLAIM_LEASE", c.ClaimLease},
		{"VISIBILITY_TIMEOUT", c.VisibilityTimeout},
		{"STARTUP_TIMEOUT", c.StartupTimeout},
		{"SHUTDOWN_TIMEOUT", c.ShutdownTimeout},
	}

	for _, duration := range durations {
		if duration.value <= 0 {
			return fmt.Errorf("%s must be greater than zero", duration.name)
		}
	}

	if c.VisibilityTimeout < time.Millisecond {
		return fmt.Errorf("VISIBILITY_TIMEOUT must be at least 1ms")
	}

	if c.RetryDelay < 0 {
		return fmt.Errorf("RETRY_DELAY must not be negative")
	}

	if c.DeferredRetryDelay < 0 {
		return fmt.Errorf("DEFERRED_RETRY_DELAY must not be negative")
	}

	if c.ProcessingDelay < 0 {
		return fmt.Errorf("PROCESSING_DELAY must not be negative")
	}

	return nil
}

func stringValue(
	lookup func(string) (string, bool),
	key string,
	fallback string,
) (string, error) {
	value, exists := lookup(key)
	if !exists {
		return fallback, nil
	}

	return value, nil
}

func intValue(
	lookup func(string) (string, bool),
	key string,
	fallback int,
) (int, error) {
	value, exists := lookup(key)
	if !exists {
		return fallback, nil
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}

	return parsed, nil
}

func durationValue(
	lookup func(string) (string, bool),
	key string,
	fallback time.Duration,
) (time.Duration, error) {
	value, exists := lookup(key)
	if !exists {
		return fallback, nil
	}

	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}

	return parsed, nil
}
