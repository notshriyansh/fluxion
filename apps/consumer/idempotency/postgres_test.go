package idempotency

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func newTestPostgresStore(
	t *testing.T,
	leaseDuration time.Duration,
) (*PostgresStore, *pgxpool.Pool, string) {
	t.Helper()

	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set; skipping PostgreSQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("create PostgreSQL pool: %v", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("connect to PostgreSQL: %v", err)
	}

	store, err := NewPostgresStore(pool, leaseDuration)
	if err != nil {
		pool.Close()
		t.Fatalf("create PostgresStore: %v", err)
	}

	token, err := newClaimToken()
	if err != nil {
		pool.Close()
		t.Fatalf("generate test event ID: %v", err)
	}

	eventID := "integration-test-" + token

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cleanupCancel()

		_, err := pool.Exec(
			cleanupCtx,
			"DELETE FROM event_idempotency WHERE event_id = $1",
			eventID,
		)
		if err != nil {
			t.Errorf("clean up test event: %v", err)
		}

		pool.Close()
	})

	return store, pool, eventID
}

func TestPostgresStoreClaimLifecycle(t *testing.T) {
	store, _, eventID := newTestPostgresStore(t, time.Second)

	ctx := context.Background()

	claim, err := store.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("TryStart: %v", err)
	}

	if claim.Status != Started {
		t.Fatalf("expected Started, got %v", claim.Status)
	}

	if claim.Token == "" {
		t.Fatal("expected a non-empty claim token")
	}

	duplicate, err := store.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("duplicate TryStart: %v", err)
	}

	if duplicate.Status != AlreadyProcessing {
		t.Fatalf("expected AlreadyProcessing, got %v", duplicate.Status)
	}

	if err := store.MarkCompleted(ctx, eventID, claim.Token); err != nil {
		t.Fatalf("MarkCompleted: %v", err)
	}

	// Create another store instance to verify that completion
	// is persisted in PostgreSQL, not just in Go memory.
	restartedStore, err := NewPostgresStore(
		store.pool,
		time.Second,
	)
	if err != nil {
		t.Fatalf("create second store: %v", err)
	}

	recovered, err := restartedStore.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("TryStart after completion: %v", err)
	}

	if recovered.Status != AlreadyCompleted {
		t.Fatalf("expected AlreadyCompleted, got %v", recovered.Status)
	}
}

func TestPostgresStoreReleaseAllowsRetry(t *testing.T) {
	store, _, eventID := newTestPostgresStore(t, time.Second)

	ctx := context.Background()

	first, err := store.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("first TryStart: %v", err)
	}

	if err := store.Release(ctx, eventID, first.Token); err != nil {
		t.Fatalf("Release: %v", err)
	}

	second, err := store.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("second TryStart: %v", err)
	}

	if second.Status != Started {
		t.Fatalf("expected Started after release, got %v", second.Status)
	}

	if second.Token == first.Token {
		t.Fatal("expected a new token after retry")
	}

	if err := store.MarkCompleted(ctx, eventID, first.Token); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("expected ErrStaleClaim for old token, got %v", err)
	}

	if err := store.MarkCompleted(ctx, eventID, second.Token); err != nil {
		t.Fatalf("MarkCompleted with new token: %v", err)
	}
}

func TestPostgresStoreExpiredLeaseCanBeReclaimed(t *testing.T) {
	store, _, eventID := newTestPostgresStore(t, 100*time.Millisecond)

	ctx := context.Background()

	oldClaim, err := store.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("first TryStart: %v", err)
	}

	time.Sleep(200 * time.Millisecond)

	newClaim, err := store.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("TryStart after lease expiry: %v", err)
	}

	if newClaim.Status != Started {
		t.Fatalf("expected Started after expiry, got %v", newClaim.Status)
	}

	if newClaim.Token == oldClaim.Token {
		t.Fatal("expected a new token after reclaim")
	}

	if err := store.MarkCompleted(ctx, eventID, oldClaim.Token); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("expected old owner to be rejected, got %v", err)
	}

	if err := store.Release(ctx, eventID, oldClaim.Token); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("expected old owner release to be rejected, got %v", err)
	}

	if err := store.MarkCompleted(ctx, eventID, newClaim.Token); err != nil {
		t.Fatalf("new owner should complete the event: %v", err)
	}
}

func TestPostgresStoreConcurrentClaims(t *testing.T) {
	store, _, eventID := newTestPostgresStore(t, 5*time.Second)

	const workers = 10

	type result struct {
		claim Claim
		err   error
	}

	start := make(chan struct{})
	results := make(chan result, workers)

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			ctx, cancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)
			defer cancel()

			claim, err := store.TryStart(ctx, eventID)

			results <- result{
				claim: claim,
				err:   err,
			}
		}()
	}

	close(start)
	wg.Wait()
	close(results)

	started := 0
	processing := 0

	var winningToken string

	for result := range results {
		if result.err != nil {
			t.Fatalf("concurrent TryStart: %v", result.err)
		}

		switch result.claim.Status {
		case Started:
			started++
			winningToken = result.claim.Token

		case AlreadyProcessing:
			processing++

		default:
			t.Fatalf("unexpected claim status: %v", result.claim.Status)
		}
	}

	if started != 1 {
		t.Fatalf("expected exactly 1 Started, got %d", started)
	}

	if processing != workers-1 {
		t.Fatalf(
			"expected %d AlreadyProcessing, got %d",
			workers-1,
			processing,
		)
	}

	if winningToken == "" {
		t.Fatal("expected winning claim token")
	}

	if err := store.MarkCompleted(
		context.Background(),
		eventID,
		winningToken,
	); err != nil {
		t.Fatalf("complete winning claim: %v", err)
	}
}

func TestPostgresStoreRejectsEmptyEventID(t *testing.T) {
	store, _, _ := newTestPostgresStore(t, time.Second)

	_, err := store.TryStart(context.Background(), "")
	if err == nil {
		t.Fatal("expected an error for empty event ID")
	}
}

func TestPostgresStoreHonorsCanceledContext(t *testing.T) {
	store, _, eventID := newTestPostgresStore(t, time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := store.TryStart(ctx, eventID)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if err := store.MarkCompleted(ctx, eventID, "token"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if err := store.Release(ctx, eventID, "token"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestPostgresStoreConstructor(t *testing.T) {
	if _, err := NewPostgresStore(nil, time.Second); err == nil {
		t.Fatal("expected error for nil pool")
	}

	_ = fmt.Sprintf("%s", "constructor validation")
}


func TestPostgresStoreRenewsActiveClaim(t *testing.T) {
    store, _, eventID := newTestPostgresStore(t, 2*time.Second)
    ctx := context.Background()

    claim, err := store.TryStart(ctx, eventID)
    if err != nil {
        t.Fatalf("TryStart: %v", err)
    }

    if claim.Status != Started {
        t.Fatalf("expected Started, got %v", claim.Status)
    }

    time.Sleep(500 * time.Millisecond)

    if err := store.Renew(ctx, eventID, claim.Token); err != nil {
        t.Fatalf("Renew: %v", err)
    }

    time.Sleep(1700 * time.Millisecond)

    result, err := store.TryStart(ctx, eventID)
    if err != nil {
        t.Fatalf("TryStart after renewal: %v", err)
    }

    if result.Status != AlreadyProcessing {
        t.Fatalf(
            "expected AlreadyProcessing after renewal, got %v",
            result.Status,
        )
    }
}


func TestPostgresStoreRejectsRenewalAfterExpiry(t *testing.T) {
    store, _, eventID := newTestPostgresStore(t, 100*time.Millisecond)
    ctx := context.Background()

    claim, err := store.TryStart(ctx, eventID)
    if err != nil {
        t.Fatalf("TryStart: %v", err)
    }

    time.Sleep(200 * time.Millisecond)

    if err := store.Renew(ctx, eventID, claim.Token); !errors.Is(err, ErrStaleClaim) {
        t.Fatalf("expected ErrStaleClaim, got %v", err)
    }
}


func TestPostgresStoreRejectsRenewalWithWrongToken(t *testing.T) {
    store, _, eventID := newTestPostgresStore(t, time.Second)
    ctx := context.Background()

    _, err := store.TryStart(ctx, eventID)
    if err != nil {
        t.Fatalf("TryStart: %v", err)
    }

    if err := store.Renew(ctx, eventID, "wrong-token"); !errors.Is(err, ErrStaleClaim) {
        t.Fatalf("expected ErrStaleClaim, got %v", err)
    }
}


func TestPostgresStoreRecoversAbandonedClaim(t *testing.T) {
	store, _, eventID := newTestPostgresStore(t, 300*time.Millisecond)
	ctx := context.Background()

	workerA, err := store.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("worker A TryStart: %v", err)
	}
	if workerA.Status != Started {
		t.Fatalf("expected worker A to start, got %v", workerA.Status)
	}

	time.Sleep(600 * time.Millisecond)

	workerB, err := store.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("worker B TryStart: %v", err)
	}
	if workerB.Status != Started {
		t.Fatalf("expected worker B to reclaim claim, got %v", workerB.Status)
	}
	if workerB.Token == workerA.Token {
		t.Fatal("expected worker B to receive a new claim token")
	}

	if err := store.MarkCompleted(ctx, eventID, workerA.Token); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("expected stale claim error for worker A completion, got %v", err)
	}
	if err := store.Release(ctx, eventID, workerA.Token); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("expected stale claim error for worker A release, got %v", err)
	}

	if err := store.MarkCompleted(ctx, eventID, workerB.Token); err != nil {
		t.Fatalf("worker B MarkCompleted: %v", err)
	}

	result, err := store.TryStart(ctx, eventID)
	if err != nil {
		t.Fatalf("TryStart after completion: %v", err)
	}
	if result.Status != AlreadyCompleted {
		t.Fatalf("expected AlreadyCompleted, got %v", result.Status)
	}
}
