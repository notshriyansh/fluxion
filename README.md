# Fluxion

**A reliable, concurrent event-processing system built with Go.**

Fluxion is an event-processing system designed to explore the engineering challenges behind reliable asynchronous workloads: concurrency, idempotency, retries, dead-letter handling, Kafka consumer groups, and observability.

It combines a Cloudflare-based event ingestion layer with a long-running Go consumer, PostgreSQL-backed processing state, and Kafka support for local experimentation and performance testing.

The project is built incrementally, with an emphasis on understanding failure semantics, testing real infrastructure integrations, and measuring system behavior rather than relying on theoretical performance claims.

## Architecture

```text
                    Event Producers
                          |
                          v
                 Cloudflare Worker
                          |
                          v
                   Cloudflare Queue
                          |
                          v
                  Go Consumer Service
                          |
                 +--------+--------+
                 |                 |
                 v                 v
          Worker Pool         Prometheus
                 |
                 v
           Event Handler
                 |
          +------+------+
          |             |
          v             v
      Processor    PostgreSQL
                   Idempotency
```

Kafka is also supported as a transport for local development, consumer-group experiments, and benchmarking.

```text
             Go Load Generator
                     |
                     v
                  Kafka
                     |
                     v
              Go Consumer
                     |
              +------+------+
              |             |
              v             v
           Processor    PostgreSQL
```

## Features

### 1. Event ingestion

- Cloudflare Worker-based HTTP event ingestion.
- Cloudflare Queues integration.
- Kafka producer support through the Go load generator.
- JSON event payloads with unique event identifiers.

### 2. Concurrent event processing

- Long-running Go consumer service.
- Configurable worker count and batch size.
- Bounded concurrent processing.
- Context-aware processing and cancellation.
- Graceful shutdown handling.
- Kafka partition processing with configurable concurrency.

### 3. Idempotency

Fluxion uses PostgreSQL to maintain event-processing state.

The idempotency layer supports:

- Event claims before processing.
- Detection of already-completed events.
- Detection of events currently being processed.
- Claim tokens and lease expiration.
- Heartbeat-based lease renewal.
- Recovery of abandoned processing claims.
- Protection against concurrent claims.

The intended processing model is **at-least-once delivery with idempotent handling**, not a guarantee of exactly-once execution.

External side effects still need their own transactional or idempotency protections.

### 4. Failure handling

Failures are classified into three categories:

| Failure type | Behavior                                                  |
| ------------ | --------------------------------------------------------- |
| Retryable    | Allow the transport's retry mechanism to retry the event. |
| Permanent    | Route the event through the permanent-failure/DLQ policy. |
| Deferred     | Delay processing when an event cannot safely proceed yet. |

Additional capabilities:

- Configurable retry delays.
- Cloudflare dead-letter queue integration.
- PostgreSQL claim release on processor failure.
- Deferred-event recovery.
- Kafka manual offset commits and partition offset restoration.

### 5. Kafka integration

Fluxion supports Kafka as an alternative event transport.

The consumer uses `franz-go` and supports:

- Kafka consumer groups.
- Multiple topic partitions.
- Manual offset commits.
- Concurrent partition processing.
- Rebalance coordination.
- Deferred offset restoration.

Kafka is currently used for local reliability experiments and controlled benchmarking.

### 6. Observability

The consumer exposes Prometheus metrics through its HTTP server.

Implemented metrics include:

| Metric                                      | Description                              |
| ------------------------------------------- | ---------------------------------------- |
| `fluxion_events_received_total`             | Events received, labelled by transport.  |
| `fluxion_events_processed_total`            | Successfully processed events.           |
| `fluxion_events_failed_total`               | Failed events, labelled by failure type. |
| `fluxion_events_retried_total`              | Retried events.                          |
| `fluxion_events_deferred_total`             | Deferred events.                         |
| `fluxion_events_acked_total`                | Acknowledged events.                     |
| `fluxion_event_processing_duration_seconds` | Processing duration histogram.           |
| `fluxion_workers_active`                    | Currently active workers.                |

The metrics can be scraped by Prometheus and used to build operational dashboards.

## Project structure

The repository is organized into separate applications for ingestion, event consumption, and load generation.

```text
fluxion/
│
├── apps/
│   ├── api/
│   │   ├── src/
│   │   └── wrangler.jsonc
│   │
│   ├── consumer/
│   │   ├── cmd/
│   │   ├── config/
│   │   ├── consumer/
│   │   │   └── kafka/
│   │   ├── idempotency/
│   │   ├── metrics/
│   │   ├── processor/
│   │   ├── scripts/
│   │   ├── experiments/
│   │   ├── go.mod
│   │   └── main.go
│   │
│   └── loadgen/
│       ├── main.go
│       ├── main_test.go
│       └── go.mod
│
├── compose.yaml
└── README.md
```

**Key components**

- `apps/api`: Cloudflare Worker responsible for accepting and publishing events.
- `apps/consumer/config`: Environment-based consumer configuration and validation.
- `apps/consumer/consumer`: Shared event-processing and transport-specific consumer logic.
- `apps/consumer/consumer/kafka`: Kafka polling, partition processing, commits, and deferred recovery.
- `apps/consumer/idempotency`: PostgreSQL-backed idempotency and claim management.
- `apps/consumer/processor`: Event decoding, validation, and processing.
- `apps/consumer/metrics`: Prometheus instrumentation.
- `apps/consumer/scripts`: Local environment setup scripts.
- `apps/consumer/experiments`: Focused Go concurrency and runtime experiments.
- `apps/loadgen`: Independent Go application for generating HTTP or Kafka workloads.

## Technology stack

| Area                  | Technology                |
| --------------------- | ------------------------- |
| Consumer service      | Go                        |
| Event ingestion       | Cloudflare Workers        |
| Managed queue         | Cloudflare Queues         |
| Alternative transport | Apache Kafka              |
| Kafka client          | franz-go                  |
| Persistence           | PostgreSQL                |
| Metrics               | Prometheus client library |
| Local infrastructure  | Docker Compose            |
| Load generation       | Go                        |

## Getting started

### Prerequisites

- Go 1.25.7
- Docker and Docker Compose
- Node.js and npm for the Cloudflare Worker
- A Cloudflare account for the managed queue integration

### Start local infrastructure

From the repository root:

```powershell
docker compose up -d postgres kafka
```

Check container status:

```powershell
docker compose ps
```

### Start the Go consumer

```powershell
cd apps/consumer
```

Configure your local environment using the provided environment script and set the transport.

For example:

```powershell
. .\scripts\set-env.ps1

$env:TRANSPORT = "kafka"
$env:KAFKA_TOPIC = "fluxion.events.test"

go run .
```

The consumer exposes its HTTP endpoints on the configured HTTP address, defaulting to `:8080`.

Health check:

```powershell
curl.exe http://localhost:8080/health
```

Prometheus metrics:

```powershell
curl.exe http://localhost:8080/metrics
```

Keep credentials in local environment configuration. Never commit tokens or database passwords.

### Run the load generator

In another terminal:

```powershell
cd apps/loadgen

$env:KAFKA_BROKERS = "localhost:9092"
$env:KAFKA_TOPIC = "fluxion.events.test"

go run . -transport kafka -events 300 -workers 3
```

The load generator reports successful and failed publishes, elapsed time, and producer publish rate.

**Note:** Successful Kafka publishing means the broker acknowledged the record. It does not mean the consumer has finished processing it.

### Run tests

From `apps/consumer`:

```powershell
go test ./...
go test -race ./...
go vet ./...
```

From `apps/loadgen`:

```powershell
go test ./...
go test -race ./...
go vet ./...
```

## Reliability model

Fluxion is designed around at-least-once event delivery.

A successful processing lifecycle is:

1. Receive an event.
2. Decode and validate the payload.
3. Acquire an idempotency claim in PostgreSQL.
4. Process the event.
5. Mark the event as completed.
6. Acknowledge or commit the corresponding transport record.

If processing fails, the handler classifies the failure and applies the appropriate retry, permanent-failure, or deferred-processing behavior.

Claims use leases so that abandoned processing attempts can eventually be recovered.

A claim heartbeat renews the lease while processing is active. If ownership cannot be renewed, processing is cancelled to reduce the risk of concurrent execution.

This architecture does not eliminate every possible duplicate side effect. Consumers of external services must still implement appropriate idempotency and transaction boundaries.

## Testing and validation

The project has been tested at multiple levels:

- Unit tests for configuration, failure classification, processing, and concurrency behavior.
- PostgreSQL integration tests for idempotency claims, lease renewal, concurrent claims, and abandoned-claim recovery.
- Cloudflare queue retry and DLQ lifecycle verification.
- Kafka producer/consumer smoke testing.
- Kafka consumer tests for offset commits, deferred recovery, and rebalance coordination.
- Race detector runs on the Go packages.

A Kafka smoke test successfully published and processed 30 events with no reported publishing failures.

Reliability tests are being extended to verify deferred-event redelivery against a real Kafka broker.

## Benchmarking

Fluxion includes a Go load generator that supports HTTP and Kafka publishing.

Initial Kafka experiments used:

- 300 events per run.
- Three Kafka partitions.
- A simulated processing delay of 100ms.
- Consumer worker configurations of 1, 2, 3, and 6.

Preliminary observations:

| Workers | Observed completion time |
| ------: | -----------------------: |
|       1 |                   34.79s |
|       2 |                   31.43s |
|       3 |                   25.48s |
|       6 |                   34.24s |

These figures are exploratory single-run measurements, not final performance benchmarks. The measurement process is being improved to remove load-generator startup overhead, repeat runs, and report more robust statistics.

The results also illustrate an important distinction: increasing the configured worker count does not necessarily increase useful concurrency. Kafka partition count, scheduling, processing behavior, and workload characteristics all influence observed throughput.

## Current development status

Implemented and tested:

- Cloudflare event ingestion.
- Go consumer and configurable worker pool.
- PostgreSQL-backed idempotency.
- Claim lease renewal and abandoned-claim recovery.
- Failure classification and retry/DLQ policies.
- Kafka producer and consumer integration.
- Deferred offset recovery logic.
- Prometheus instrumentation.
- Go load generator.

In progress:

- Real-broker deferred-event recovery verification.
- Repeatable Kafka worker-count benchmarks.
- Final benchmark documentation.
- Operational dashboard and reproducible project demonstration.

## Project goals

Fluxion is also a practical exploration of backend and distributed-systems concepts:

- Go concurrency and goroutine lifecycle management.
- Queue-based asynchronous processing.
- At-least-once delivery and idempotency.
- Distributed coordination through leases.
- Kafka partitions and consumer groups.
- Retry and dead-letter strategies.
- Graceful shutdown and cancellation.
- Metrics-driven performance analysis.

The objective is to build a system whose behavior can be explained, tested, and measured—not just one that works on the happy path.
