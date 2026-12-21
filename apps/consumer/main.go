package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/notshriyansh/fluxion/consumer/config"
	"github.com/notshriyansh/fluxion/consumer/consumer"
	kafkaconsumer "github.com/notshriyansh/fluxion/consumer/consumer/kafka"
	"github.com/notshriyansh/fluxion/consumer/idempotency"
	fluxionmetrics "github.com/notshriyansh/fluxion/consumer/metrics"
	"github.com/notshriyansh/fluxion/consumer/processor"
	"github.com/notshriyansh/fluxion/consumer/queue"
)

type eventRunner interface {
	Run(ctx context.Context) error
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	startupCtx, startupCancel := context.WithTimeout(ctx, cfg.StartupTimeout)
	defer startupCancel()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}

	pool, err := pgxpool.New(startupCtx, databaseURL)
	if err != nil {
		return fmt.Errorf("create PostgreSQL connection pool: %w", err)
	}
	defer pool.Close()

	if err := pool.Ping(startupCtx); err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", err)
	}

	log.Println("connected to PostgreSQL")

	appMetrics := fluxionmetrics.New()

	idempotencyStore, err := idempotency.NewPostgresStore(pool, cfg.ClaimLease)
	if err != nil {
		return fmt.Errorf("initialize PostgreSQL idempotency store: %w", err)
	}

	eventProcessor := processor.NewEventProcessorWithOptions(
		cfg.ProcessingDelay,
		false,
	)
	handler := consumer.NewHandler(eventProcessor, idempotencyStore)

	eventConsumer, closeConsumer, err := newEventConsumer(
		startupCtx,
		handler,
		appMetrics,
		cfg,
	)
	if err != nil {
		return err
	}

	consumerErr := make(chan error, 1)

	go func() {
		consumerErr <- eventConsumer.Run(ctx)
	}()

	mux := http.NewServeMux()

	mux.Handle("/metrics", appMetrics.Handler())

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErr := make(chan error, 1)

	go func() {
		log.Printf("Fluxion consumer listening on %s", cfg.HTTPAddr)

		err := server.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
			return
		}

		serverErr <- nil
	}()

	var runErr error
	consumerFinished := false

	select {
	case <-ctx.Done():
		log.Println("shutdown signal received")

	case err := <-consumerErr:
		consumerFinished = true
		if err != nil && !errors.Is(err, context.Canceled) {
			runErr = fmt.Errorf("consumer stopped unexpectedly: %w", err)
		} else {
			log.Println("consumer stopped")
		}

	case err := <-serverErr:
		if err != nil {
			runErr = fmt.Errorf("HTTP server failed: %w", err)
		}
	}

	stop()

	shutdownCtx, shutdownCancel := context.WithTimeout(
		context.Background(),
		cfg.ShutdownTimeout,
	)

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown: %v", err)
	}

	shutdownCancel()

	if !consumerFinished {
		consumerShutdownCtx, consumerShutdownCancel := context.WithTimeout(
			context.Background(),
			cfg.ShutdownTimeout,
		)

		select {
		case err := <-consumerErr:
			if err != nil && !errors.Is(err, context.Canceled) && runErr == nil {
				runErr = fmt.Errorf("consumer shutdown: %w", err)
			}

		case <-consumerShutdownCtx.Done():
			runErr = errors.Join(
				runErr,
				fmt.Errorf("consumer shutdown timed out: %w", consumerShutdownCtx.Err()),
			)
		}

		consumerShutdownCancel()
	}

	closeConsumer()

	log.Println("Fluxion consumer shutdown complete")

	return runErr
}

func newEventConsumer(
	ctx context.Context,
	handler *consumer.Handler,
	appMetrics *fluxionmetrics.Metrics,
	cfg config.Config,
) (eventRunner, func(), error) {
	switch cfg.Transport {
	case "cloudflare":
		accountID := os.Getenv("CLOUDFLARE_ACCOUNT_ID")
		queueID := os.Getenv("CLOUDFLARE_QUEUE_ID")
		token := os.Getenv("CLOUDFLARE_API_TOKEN")

		if accountID == "" || queueID == "" || token == "" {
			return nil, nil, errors.New(
				"Cloudflare transport requires CLOUDFLARE_ACCOUNT_ID, CLOUDFLARE_QUEUE_ID, and CLOUDFLARE_API_TOKEN",
			)
		}

		queueClient := queue.NewClient(accountID, queueID, token)

		eventConsumer := consumer.NewWithHandler(
			queueClient,
			handler,
			cfg.WorkerCount,
			cfg.BatchSize,
		).WithMetrics(appMetrics)

		eventConsumer, err := eventConsumer.WithSettings(consumer.Settings{
			VisibilityTimeout:  cfg.VisibilityTimeout,
			RetryDelay:         cfg.RetryDelay,
			DeferredRetryDelay: cfg.DeferredRetryDelay,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("configure Cloudflare consumer: %w", err)
		}

		log.Printf(
			"using Cloudflare Queue transport (workers=%d, batch_size=%d)",
			cfg.WorkerCount,
			cfg.BatchSize,
		)

		return eventConsumer, func() {}, nil

	case "kafka":
		brokersValue := os.Getenv("KAFKA_BROKERS")
		topic := os.Getenv("KAFKA_TOPIC")
		group := os.Getenv("KAFKA_CONSUMER_GROUP")

		if brokersValue == "" || topic == "" || group == "" {
			return nil, nil, errors.New(
				"Kafka transport requires KAFKA_BROKERS, KAFKA_TOPIC, and KAFKA_CONSUMER_GROUP",
			)
		}

		var brokers []string
		for _, broker := range strings.Split(brokersValue, ",") {
			broker = strings.TrimSpace(broker)
			if broker != "" {
				brokers = append(brokers, broker)
			}
		}

		if len(brokers) == 0 {
			return nil, nil, errors.New("KAFKA_BROKERS must contain at least one broker")
		}

		client, err := kgo.NewClient(
			kgo.SeedBrokers(brokers...),
			kgo.ConsumeTopics(topic),
			kgo.ConsumerGroup(group),
			kgo.DisableAutoCommit(),
			kgo.BlockRebalanceOnPoll(),
		)
		if err != nil {
			return nil, nil, fmt.Errorf("create Kafka client: %w", err)
		}

		if err := client.Ping(ctx); err != nil {
			client.Close()
			return nil, nil, fmt.Errorf("connect to Kafka: %w", err)
		}

		eventConsumer, err := kafkaconsumer.New(client, handler)
		if err != nil {
			client.Close()
			return nil, nil, fmt.Errorf("create Kafka consumer: %w", err)
		}

		eventConsumer, err = eventConsumer.WithWorkers(cfg.WorkerCount)
		if err != nil {
			client.Close()
			return nil, nil, fmt.Errorf("configure Kafka workers: %w", err)
		}

		eventConsumer, err = eventConsumer.WithDeferredRetryDelay(
			cfg.DeferredRetryDelay,
		)
		if err != nil {
			client.Close()
			return nil, nil, fmt.Errorf(
				"configure Kafka deferred retry delay: %w",
				err,
			)
		}

		eventConsumer.WithMetrics(appMetrics)

		log.Printf(
			"using Kafka transport (brokers=%v, topic=%s, group=%s)",
			brokers,
			topic,
			group,
		)

		return eventConsumer, eventConsumer.Close, nil

	default:
		return nil, nil, fmt.Errorf(
			"unsupported TRANSPORT %q: expected cloudflare or kafka",
			cfg.Transport,
		)
	}
}
