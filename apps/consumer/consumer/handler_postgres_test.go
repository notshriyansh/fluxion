package consumer

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/notshriyansh/fluxion/consumer/idempotency"
)

func TestConcurrentDuplicateWithPostgres(t *testing.T) {
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("create PostgreSQL pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
	})

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}

	store, err := idempotency.NewPostgresStore(pool, 5*time.Second)
	if err != nil {
		t.Fatalf("create PostgreSQL store: %v", err)
	}

	eventID := "handler-concurrent-test-" + time.Now().Format("20060102150405.000000000")

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM event_idempotency WHERE event_id = $1",
			eventID,
		)
		if err != nil {
			t.Errorf("clean up test event: %v", err)
		}
	})

	eventBody := `{"id":"` + eventID + `","event":"user.created","userId":"user-123"}`

	eventProcessor := &blockingProcessor{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}

	handler := NewHandler(eventProcessor, store)

	firstResult := make(chan error, 1)
	go func() {
		firstResult <- handler.Handle(ctx, eventBody)
	}()

	select {
	case <-eventProcessor.started:
	case <-ctx.Done():
		close(eventProcessor.release)
		t.Fatal("first delivery did not start processing")
	}

	secondResult := make(chan error, 1)
	go func() {
		secondResult <- handler.Handle(ctx, eventBody)
	}()

	select {
	case err := <-secondResult:
		if err == nil || !strings.Contains(err.Error(), "already processing") {
			close(eventProcessor.release)
			t.Fatalf("expected deferred duplicate, got %v", err)
		}
	case <-ctx.Done():
		close(eventProcessor.release)
		t.Fatal("second delivery did not return")
	}

	if got := eventProcessor.calls.Load(); got != 1 {
		close(eventProcessor.release)
		t.Fatalf("expected one processor call, got %d", got)
	}

	close(eventProcessor.release)

	select {
	case err := <-firstResult:
		if err != nil {
			t.Fatalf("first delivery failed: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("first delivery did not complete")
	}

	var status string
	var attemptCount int

	err = pool.QueryRow(
		ctx,
		`SELECT status, attempt_count
		 FROM event_idempotency
		 WHERE event_id = $1`,
		eventID,
	).Scan(&status, &attemptCount)
	if err != nil {
		t.Fatalf("query idempotency record: %v", err)
	}

	if status != "COMPLETED" {
		t.Fatalf("expected COMPLETED status, got %s", status)
	}

	if attemptCount != 1 {
		t.Fatalf("expected attempt_count=1, got %d", attemptCount)
	}
}

func TestHandlerHeartbeatPreventsPostgresClaimExpiry(t *testing.T) {
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("create PostgreSQL pool: %v", err)
	}

	eventID := "handler-heartbeat-test-" + time.Now().Format("20060102150405.000000000")

	t.Cleanup(func() {
		pool.Close()
	})

	t.Cleanup(func() {
		_, err := pool.Exec(
			context.Background(),
			"DELETE FROM event_idempotency WHERE event_id = $1",
			eventID,
		)
		if err != nil {
			t.Errorf("clean up test event: %v", err)
		}
	})

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}

	store, err := idempotency.NewPostgresStore(pool, 300*time.Millisecond)
	if err != nil {
		t.Fatalf("create PostgreSQL store: %v", err)
	}

	eventBody := `{"id":"` + eventID + `","event":"user.created","userId":"user-123"}`

	eventProcessor := &blockingProcessor{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}

	handler := NewHandler(eventProcessor, store)

	firstResult := make(chan error, 1)
	go func() {
		firstResult <- handler.Handle(ctx, eventBody)
	}()

	select {
	case <-eventProcessor.started:
	case <-ctx.Done():
		close(eventProcessor.release)
		t.Fatal("processor did not start")
	}

	select {
	case <-time.After(500 * time.Millisecond):
	case <-ctx.Done():
		close(eventProcessor.release)
		t.Fatal("context expired while waiting for heartbeat")
	}

	duplicate, err := store.TryStart(ctx, eventID)
	if err != nil {
		close(eventProcessor.release)
		t.Fatalf("attempt duplicate claim: %v", err)
	}

	if duplicate.Status != idempotency.AlreadyProcessing {
		close(eventProcessor.release)
		t.Fatalf(
			"expected heartbeat to preserve active claim, got status %d",
			duplicate.Status,
		)
	}

	close(eventProcessor.release)

	select {
	case err := <-firstResult:
		if err != nil {
			t.Fatalf("first delivery failed: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("first delivery did not complete")
	}

	var status string
	err = pool.QueryRow(
		ctx,
		`SELECT status FROM event_idempotency WHERE event_id = $1`,
		eventID,
	).Scan(&status)
	if err != nil {
		t.Fatalf("query idempotency record: %v", err)
	}

	if status != "COMPLETED" {
		t.Fatalf("expected COMPLETED status, got %s", status)
	}

	if got := eventProcessor.calls.Load(); got != 1 {
		t.Fatalf("expected one processor call, got %d", got)
	}
}
