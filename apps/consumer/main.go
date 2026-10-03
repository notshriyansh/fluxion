package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/notshriyansh/fluxion/consumer/consumer"
	"github.com/notshriyansh/fluxion/consumer/idempotency"
	"github.com/notshriyansh/fluxion/consumer/processor"
	"github.com/notshriyansh/fluxion/consumer/queue"
)

func main() {
	accountID := os.Getenv("CLOUDFLARE_ACCOUNT_ID")
	queueID := os.Getenv("CLOUDFLARE_QUEUE_ID")
	token := os.Getenv("CLOUDFLARE_API_TOKEN")

	if accountID == "" || queueID == "" || token == "" {
		log.Fatal("missing Cloudflare environment variables")
	}

	queueClient := queue.NewClient(
		accountID,
		queueID,
		token,
	)

	eventProcessor := processor.NewEventProcessor()

	idempotencyStore := idempotency.NewMemoryStore()

	eventConsumer := consumer.New(
		queueClient,
		eventProcessor,
		idempotencyStore,
		10,
		10,
	)

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	go func() {
		if err := eventConsumer.Run(ctx); err != nil &&
			!errors.Is(err, context.Canceled) {
			log.Printf("consumer stopped: %v", err)
			stop()
		}
	}()

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)

		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	log.Println("Fluxion consumer listening on :8080")

	if err := http.ListenAndServe(":8080", nil); err != nil {
		log.Fatal(err)
	}
}
