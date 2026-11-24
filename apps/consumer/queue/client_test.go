package queue

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestClientResolveSerializesAcksAndRetries(t *testing.T) {
	var receivedMethod string
	var receivedPath string
	var receivedAuthorization string
	var receivedContentType string

	var receivedPayload struct {
		Acks []struct {
			LeaseID      string `json:"lease_id"`
			DelaySeconds *int   `json:"delay_seconds"`
		} `json:"acks"`
		Retries []struct {
			LeaseID      string `json:"lease_id"`
			DelaySeconds *int   `json:"delay_seconds"`
		} `json:"retries"`
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedMethod = r.Method
		receivedPath = r.URL.Path
		receivedAuthorization = r.Header.Get("Authorization")
		receivedContentType = r.Header.Get("Content-Type")

		if err := json.NewDecoder(r.Body).Decode(&receivedPayload); err != nil {
			t.Errorf("decode request body: %v", err)
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"success":true,"errors":[]}`))
	}))
	defer server.Close()

	targetURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatalf("parse test server URL: %v", err)
	}

	client := NewClient("account-123", "queue-456", "test-token")
	client.http = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			cloned := req.Clone(req.Context())
			cloned.URL.Scheme = targetURL.Scheme
			cloned.URL.Host = targetURL.Host

			return http.DefaultTransport.RoundTrip(cloned)
		}),
	}

	err = client.Resolve(
		context.Background(),
		[]string{"lease-ack"},
		[]Retry{
			{
				LeaseID:      "lease-retry",
				DelaySeconds: 5,
			},
		},
	)
	if err != nil {
		t.Fatalf("Resolve returned an unexpected error: %v", err)
	}

	if receivedMethod != http.MethodPost {
		t.Errorf("expected method POST, got %q", receivedMethod)
	}

	expectedPath := "/client/v4/accounts/account-123/queues/queue-456/messages/ack"
	if receivedPath != expectedPath {
		t.Errorf("expected path %q, got %q", expectedPath, receivedPath)
	}

	if receivedAuthorization != "Bearer test-token" {
		t.Errorf("unexpected Authorization header: %q", receivedAuthorization)
	}

	if receivedContentType != "application/json" {
		t.Errorf("expected application/json content type, got %q", receivedContentType)
	}

	if len(receivedPayload.Acks) != 1 {
		t.Fatalf("expected 1 ACK, got %d", len(receivedPayload.Acks))
	}

	if receivedPayload.Acks[0].LeaseID != "lease-ack" {
		t.Errorf("expected ACK lease ID lease-ack, got %q", receivedPayload.Acks[0].LeaseID)
	}

	if receivedPayload.Acks[0].DelaySeconds != nil {
		t.Errorf("ACK should not contain delay_seconds, got %d", *receivedPayload.Acks[0].DelaySeconds)
	}

	if len(receivedPayload.Retries) != 1 {
		t.Fatalf("expected 1 retry, got %d", len(receivedPayload.Retries))
	}

	retry := receivedPayload.Retries[0]

	if retry.LeaseID != "lease-retry" {
		t.Errorf("expected retry lease ID lease-retry, got %q", retry.LeaseID)
	}

	if retry.DelaySeconds == nil {
		t.Fatal("expected retry to contain delay_seconds")
	}

	if *retry.DelaySeconds != 5 {
		t.Errorf("expected retry delay 5, got %d", *retry.DelaySeconds)
	}
}
