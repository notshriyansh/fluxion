package idempotency

import (
	"context"
	"testing"
)

func TestMemoryStoreStartsNewEvent(t *testing.T) {
	store := NewMemoryStore()

	result, err := store.TryStart(
		context.Background(),
		"evt_123",
	)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if result != Started {
		t.Fatalf("expected Started, got %v", result)
	}
}

func TestMemoryStoreDetectsProcessingEvent(t *testing.T) {
	store := NewMemoryStore()

	ctx := context.Background()

	first, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("first TryStart failed: %v", err)
	}

	if first != Started {
		t.Fatalf("expected first attempt to return Started, got %v", first)
	}

	second, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("second TryStart failed: %v", err)
	}

	if second != AlreadyProcessing {
		t.Fatalf(
			"expected AlreadyProcessing, got %v",
			second,
		)
	}
}

func TestMemoryStoreDetectsCompletedEvent(t *testing.T) {
	store := NewMemoryStore()

	ctx := context.Background()

	_, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("TryStart failed: %v", err)
	}

	if err := store.MarkCompleted(ctx, "evt_123"); err != nil {
		t.Fatalf("MarkCompleted failed: %v", err)
	}

	result, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("second TryStart failed: %v", err)
	}

	if result != AlreadyCompleted {
		t.Fatalf(
			"expected AlreadyCompleted, got %v",
			result,
		)
	}
}

func TestMemoryStoreHandlesDifferentEventsIndependently(t *testing.T) {
	store := NewMemoryStore()

	ctx := context.Background()

	first, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("first TryStart failed: %v", err)
	}

	second, err := store.TryStart(ctx, "evt_456")
	if err != nil {
		t.Fatalf("second TryStart failed: %v", err)
	}

	if first != Started {
		t.Fatalf("expected evt_123 to start, got %v", first)
	}

	if second != Started {
		t.Fatalf("expected evt_456 to start, got %v", second)
	}
}

func TestMemoryStoreRespectsContextCancellation(t *testing.T) {
	store := NewMemoryStore()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := store.TryStart(ctx, "evt_123")
	if err == nil {
		t.Fatal("expected TryStart to return context error")
	}

	if err := store.MarkCompleted(ctx, "evt_123"); err == nil {
		t.Fatal("expected MarkCompleted to return context error")
	}
}

func TestMemoryStoreAllowsRetryAfterRelease(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()

	first, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("first TryStart failed: %v", err)
	}
	if first != Started {
		t.Fatalf("expected Started, got %v", first)
	}

	if err := store.Release(ctx, "evt_123"); err != nil {
		t.Fatalf("Release failed: %v", err)
	}

	retry, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("retry TryStart failed: %v", err)
	}
	if retry != Started {
		t.Fatalf("expected retry to return Started, got %v", retry)
	}
}
