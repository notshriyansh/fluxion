package processor

import (
	"testing"
)

func TestDecodeEvent(t *testing.T) {
	body := `{
		"id": "evt_123",
		"event": "user.created",
		"userId": "user-123"
	}`

	event, err := DecodeEvent(body)
	if err != nil {
		t.Fatalf("expected event to decode, got error: %v", err)
	}

	if event.ID != "evt_123" {
		t.Fatalf("expected ID evt_123, got %s", event.ID)
	}

	if event.Event != "user.created" {
		t.Fatalf("expected event user.created, got %s", event.Event)
	}

	if event.UserID != "user-123" {
		t.Fatalf("expected userId user-123, got %s", event.UserID)
	}
}

func TestDecodeEventRequiresID(t *testing.T) {
	body := `{
		"event": "user.created",
		"userId": "user-123"
	}`

	_, err := DecodeEvent(body)
	if err == nil {
		t.Fatal("expected missing event ID to return an error")
	}
}

func TestDecodeEventRequiresEventType(t *testing.T) {
	body := `{
		"id": "evt_123",
		"userId": "user-123"
	}`

	_, err := DecodeEvent(body)
	if err == nil {
		t.Fatal("expected missing event type to return an error")
	}
}

func TestDecodeEventRequiresUserID(t *testing.T) {
	body := `{
		"id": "evt_123",
		"event": "user.created"
	}`

	_, err := DecodeEvent(body)
	if err == nil {
		t.Fatal("expected missing userId to return an error")
	}
}