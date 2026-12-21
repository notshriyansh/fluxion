package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateConfig(t *testing.T) {
	tests := []struct {
		name    string
		config  Config
		wantErr bool
	}{
		{
			name: "valid config",
			config: Config{
				TargetURL: "http://localhost:8080/v1/events",
				Events:    10,
				Workers:   2,
				Timeout:   5 * time.Second,
			},
		},
		{
			name: "empty URL",
			config: Config{
				Events:  10,
				Workers: 2,
				Timeout: 5 * time.Second,
			},
			wantErr: true,
		},
		{
			name: "zero events",
			config: Config{
				TargetURL: "http://localhost:8080/v1/events",
				Workers:   2,
				Timeout:   5 * time.Second,
			},
			wantErr: true,
		},
		{
			name: "zero workers",
			config: Config{
				TargetURL: "http://localhost:8080/v1/events",
				Events:    10,
				Timeout:   5 * time.Second,
			},
			wantErr: true,
		},
		{
			name: "zero timeout",
			config: Config{
				TargetURL: "http://localhost:8080/v1/events",
				Events:    10,
				Workers:   2,
			},
			wantErr: true,
		},
		{
			name: "Kafka config without brokers",
			config: Config{
				Transport:  "kafka",
				KafkaTopic: "fluxion.events.test",
				Events:     10,
				Workers:    2,
				Timeout:    5 * time.Second,
			},
			wantErr: true,
		},
		{
			name: "Kafka config without topic",
			config: Config{
				Transport:    "kafka",
				KafkaBrokers: []string{"localhost:9092"},
				Events:       10,
				Workers:      2,
				Timeout:      5 * time.Second,
			},
			wantErr: true,
		},
		{
			name: "valid Kafka config",
			config: Config{
				Transport:    "kafka",
				KafkaBrokers: []string{"localhost:9092"},
				KafkaTopic:   "fluxion.events.test",
				Events:       10,
				Workers:      2,
				Timeout:      5 * time.Second,
			},
		},
		{
			name: "unsupported transport",
			config: Config{
				Transport: "rabbitmq",
				Events:    10,
				Workers:   2,
				Timeout:   5 * time.Second,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateConfig(tt.config)

			if (err != nil) != tt.wantErr {
				t.Fatalf("validateConfig() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestPublishRequiresHTTP202(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		wantErr    bool
	}{
		{name: "accepted", statusCode: http.StatusAccepted},
		{name: "OK is not accepted", statusCode: http.StatusOK, wantErr: true},
		{name: "server error", statusCode: http.StatusInternalServerError, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.statusCode)
			}))
			defer server.Close()

			client := server.Client()
			payload := EventPayload{
				ID:     "test-event-1",
				Event:  "loadgen.event",
				UserID: "test-user-1",
			}

			err := publishHTTP(t.Context(), client, server.URL, payload)

			if (err != nil) != tt.wantErr {
				t.Fatalf("publish() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestGenerateAccountsForEveryEvent(t *testing.T) {
	const (
		eventCount  = 100
		workerCount = 5
	)

	var received atomic.Int64
	var mu sync.Mutex
	seenIDs := make(map[string]struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()

		var payload EventPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "invalid payload", http.StatusBadRequest)
			return
		}

		mu.Lock()
		if _, exists := seenIDs[payload.ID]; exists {
			mu.Unlock()
			http.Error(w, "duplicate event ID", http.StatusConflict)
			return
		}
		seenIDs[payload.ID] = struct{}{}
		mu.Unlock()

		received.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	cfg := Config{
		TargetURL: server.URL,
		Events:    eventCount,
		Workers:   workerCount,
		Timeout:   5 * time.Second,
	}

	publisher := &httpPublisher{
		client:    server.Client(),
		targetURL: server.URL,
	}
	summary := generate(t.Context(), publisher, cfg, "test-run")

	if summary.Total != eventCount {
		t.Errorf("total = %d, want %d", summary.Total, eventCount)
	}
	if summary.Succeeded != eventCount {
		t.Errorf("succeeded = %d, want %d", summary.Succeeded, eventCount)
	}
	if summary.Failed != 0 {
		t.Errorf("failed = %d, want 0", summary.Failed)
	}
	if received.Load() != eventCount {
		t.Errorf("server received %d events, want %d", received.Load(), eventCount)
	}
	if len(seenIDs) != eventCount {
		t.Errorf("unique IDs = %d, want %d", len(seenIDs), eventCount)
	}
}

func TestGenerateCountsFailedRequests(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload EventPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "invalid payload", http.StatusBadRequest)
			return
		}

		if strings.HasSuffix(payload.ID, "-2") {
			http.Error(w, "temporary failure", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	cfg := Config{
		TargetURL: server.URL,
		Events:    10,
		Workers:   3,
		Timeout:   5 * time.Second,
	}

	publisher := &httpPublisher{
		client:    server.Client(),
		targetURL: server.URL,
	}
	summary := generate(t.Context(), publisher, cfg, "failure-test")

	if summary.Succeeded != 9 {
		t.Errorf("succeeded = %d, want 9", summary.Succeeded)
	}
	if summary.Failed != 1 {
		t.Errorf("failed = %d, want 1", summary.Failed)
	}
	if summary.Succeeded+summary.Failed != summary.Total {
		t.Errorf("succeeded + failed = %d, total = %d",
			summary.Succeeded+summary.Failed, summary.Total)
	}
}

func TestNewRunID(t *testing.T) {
	first, err := newRunID()
	if err != nil {
		t.Fatalf("newRunID() error: %v", err)
	}

	second, err := newRunID()
	if err != nil {
		t.Fatalf("newRunID() error: %v", err)
	}

	if first == second {
		t.Fatalf("generated duplicate run IDs: %s", first)
	}

	if len(first) != 16 {
		t.Errorf("run ID length = %d, want 16", len(first))
	}
}
