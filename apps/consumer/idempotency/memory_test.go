package idempotency

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemoryStoreStartsNewEvent(t *testing.T) {
	store := NewMemoryStore()

	claim, err := store.TryStart(context.Background(), "evt_123")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if claim.Status != Started {
		t.Fatalf("expected Started, got %v", claim.Status)
	}
	if claim.Token == "" {
		t.Fatal("expected a non-empty claim token")
	}
}

func TestMemoryStoreDetectsProcessingEvent(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()

	first, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("first TryStart failed: %v", err)
	}
	if first.Status != Started {
		t.Fatalf("expected Started, got %v", first.Status)
	}

	second, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("second TryStart failed: %v", err)
	}
	if second.Status != AlreadyProcessing {
		t.Fatalf("expected AlreadyProcessing, got %v", second.Status)
	}
	if second.Token != "" {
		t.Fatal("expected no token when another claim owns the event")
	}
}

func TestMemoryStoreDetectsCompletedEvent(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()

	claim, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("TryStart failed: %v", err)
	}

	if err := store.MarkCompleted(ctx, "evt_123", claim.Token); err != nil {
		t.Fatalf("MarkCompleted failed: %v", err)
	}

	result, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("second TryStart failed: %v", err)
	}
	if result.Status != AlreadyCompleted {
		t.Fatalf("expected AlreadyCompleted, got %v", result.Status)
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

	if first.Status != Started {
		t.Fatalf("expected evt_123 to start, got %v", first.Status)
	}
	if second.Status != Started {
		t.Fatalf("expected evt_456 to start, got %v", second.Status)
	}
	if first.Token == second.Token {
		t.Fatal("expected distinct claim tokens for different events")
	}
}

func TestMemoryStoreRespectsContextCancellation(t *testing.T) {
	store := NewMemoryStore()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := store.TryStart(ctx, "evt_123"); err == nil {
		t.Fatal("expected TryStart to return context error")
	}

	if err := store.MarkCompleted(ctx, "evt_123", "token"); err == nil {
		t.Fatal("expected MarkCompleted to return context error")
	}

	if err := store.Release(ctx, "evt_123", "token"); err == nil {
		t.Fatal("expected Release to return context error")
	}

	if err := store.Renew(ctx, "evt_123", "token"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected Renew to return context error, got %v", err)
	}
}

func TestMemoryStoreAllowsRetryAfterRelease(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()

	first, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("first TryStart failed: %v", err)
	}
	if first.Status != Started {
		t.Fatalf("expected Started, got %v", first.Status)
	}

	if err := store.Release(ctx, "evt_123", first.Token); err != nil {
		t.Fatalf("Release failed: %v", err)
	}

	retry, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("retry TryStart failed: %v", err)
	}
	if retry.Status != Started {
		t.Fatalf("expected retry to return Started, got %v", retry.Status)
	}
	if retry.Token == first.Token {
		t.Fatal("expected retry to receive a new claim token")
	}
}

func TestMemoryStoreRejectsStaleClaimAfterExpiry(t *testing.T) {
	store := NewMemoryStore(50 * time.Millisecond)
	ctx := context.Background()

	first, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("first TryStart failed: %v", err)
	}

	time.Sleep(75 * time.Millisecond)

	second, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("second TryStart failed: %v", err)
	}
	if second.Status != Started {
		t.Fatalf("expected expired claim to be reclaimed, got %v", second.Status)
	}
	if second.Token == first.Token {
		t.Fatal("expected reclaimed claim to have a new token")
	}

	if err := store.MarkCompleted(ctx, "evt_123", first.Token); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("expected stale completion to be rejected, got %v", err)
	}

	if err := store.Release(ctx, "evt_123", first.Token); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("expected stale release to be rejected, got %v", err)
	}

	current, err := store.TryStart(ctx, "evt_123")
	if err != nil {
		t.Fatalf("TryStart after stale operations failed: %v", err)
	}
	if current.Status != AlreadyProcessing {
		t.Fatalf("expected current claim to remain processing, got %v", current.Status)
	}

	if err := store.MarkCompleted(ctx, "evt_123", second.Token); err != nil {
		t.Fatalf("current owner should be able to complete claim: %v", err)
	}
}

func TestMemoryStoreRejectsEmptyEventID(t *testing.T) {
	store := NewMemoryStore()

	if _, err := store.TryStart(context.Background(), ""); err == nil {
		t.Fatal("expected empty event ID to be rejected")
	}
}


func TestMemoryStoreRenewsActiveClaim(t *testing.T) {
    store := NewMemoryStore(2 * time.Second)
    ctx := context.Background()

    claim, err := store.TryStart(ctx, "evt_renew")
    if err != nil {
        t.Fatalf("TryStart: %v", err)
    }

    time.Sleep(500 * time.Millisecond)

    if err := store.Renew(ctx, "evt_renew", claim.Token); err != nil {
        t.Fatalf("Renew: %v", err)
    }

    time.Sleep(1700 * time.Millisecond)

    result, err := store.TryStart(ctx, "evt_renew")
    if err != nil {
        t.Fatalf("TryStart after renewal: %v", err)
    }

    if result.Status != AlreadyProcessing {
        t.Fatalf("expected AlreadyProcessing after renewal, got %v", result.Status)
    }
}

func TestMemoryStoreRejectsRenewalAfterExpiry(t *testing.T) {
    store := NewMemoryStore(50 * time.Millisecond)
    ctx := context.Background()

    claim, err := store.TryStart(ctx, "evt_expired")
    if err != nil {
        t.Fatalf("TryStart: %v", err)
    }

    time.Sleep(75 * time.Millisecond)

    if err := store.Renew(ctx, "evt_expired", claim.Token); !errors.Is(err, ErrStaleClaim) {
        t.Fatalf("expected ErrStaleClaim, got %v", err)
    }
}

func TestMemoryStoreRejectsRenewalWithWrongToken(t *testing.T) {
    store := NewMemoryStore()
    ctx := context.Background()

    _, err := store.TryStart(ctx, "evt_wrong_token")
    if err != nil {
        t.Fatalf("TryStart: %v", err)
    }

    if err := store.Renew(ctx, "evt_wrong_token", "wrong-token"); !errors.Is(err, ErrStaleClaim) {
        t.Fatalf("expected ErrStaleClaim, got %v", err)
    }
}
