package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/notshriyansh/fluxion/consumer/consumer"
	"github.com/notshriyansh/fluxion/consumer/idempotency"
	"github.com/notshriyansh/fluxion/consumer/processor"
	"github.com/notshriyansh/fluxion/consumer/queue"
)

const (
	consumerWorkers = 10
	batchSize       = 10
	claimLease      = 30 * time.Second
)

func main() {
	accountID := os.Getenv("CLOUDFLARE_ACCOUNT_ID")
	queueID := os.Getenv("CLOUDFLARE_QUEUE_ID")
	token := os.Getenv("CLOUDFLARE_API_TOKEN")
	databaseURL := os.Getenv("DATABASE_URL")

	if accountID == "" || queueID == "" || token == "" {
		log.Fatal("missing Cloudflare environment variables")
	}

	if databaseURL == "" {
		log.Fatal("DATABASE_URL is required")
	}

	startupCtx, startupCancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer startupCancel()

	pool, err := pgxpool.New(startupCtx, databaseURL)
	if err != nil {
		log.Fatalf("create PostgreSQL connection pool: %v", err)
	}

	if err := pool.Ping(startupCtx); err != nil {
		pool.Close()
		log.Fatalf("connect to PostgreSQL: %v", err)
	}

	log.Println("connected to PostgreSQL")

	idempotencyStore, err := idempotency.NewPostgresStore(
		pool,
		claimLease,
	)
	if err != nil {
		pool.Close()
		log.Fatalf("initialize PostgreSQL idempotency store: %v", err)
	}

	queueClient := queue.NewClient(
		accountID,
		queueID,
		token,
	)

	eventProcessor := processor.NewEventProcessor()

	eventConsumer := consumer.New(
		queueClient,
		eventProcessor,
		idempotencyStore,
		consumerWorkers,
		batchSize,
	)

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// 6. Start consumer in the background.
	consumerErr := make(chan error, 1)

	go func() {
		consumerErr <- eventConsumer.Run(ctx)
	}()

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)

		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	server := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErr := make(chan error, 1)

	go func() {
		log.Println("Fluxion consumer listening on :8080")

		err := server.ListenAndServe()

		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
			return
		}

		serverErr <- nil
	}()

	select {
	case <-ctx.Done():
		log.Println("shutdown signal received")

	case err := <-consumerErr:
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("consumer stopped unexpectedly: %v", err)
		} else {
			log.Println("consumer stopped")
		}

	case err := <-serverErr:
		if err != nil {
			log.Printf("HTTP server failed: %v", err)
		} else {
			log.Println("HTTP server stopped")
		}
	}

	stop()

	shutdownCtx, shutdownCancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown: %v", err)
	}

	shutdownCancel()

	select {
	case err := <-consumerErr:
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("consumer shutdown error: %v", err)
		}

	case <-time.After(10 * time.Second):
		log.Println("consumer shutdown timed out")
	}

	pool.Close()

	log.Println("Fluxion consumer shutdown complete")
}
