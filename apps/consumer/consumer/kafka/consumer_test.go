package kafka

import (
	"context"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coreconsumer "github.com/notshriyansh/fluxion/consumer/consumer"
	fluxionmetrics "github.com/notshriyansh/fluxion/consumer/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeKafkaClient struct {
	partitions []partitionFetch
	polls      [][]partitionFetch
	pollCalls  int
	committed  []*kgo.Record
	commitErr  error
	allowCalls int
	closeCalls int
	offsets    map[string]map[int32]kgo.EpochOffset
	callOrder  []string
	onPoll     func()
}

func (f *fakeKafkaClient) PollRecords(
	ctx context.Context,
	maxPollRecords int,
) []partitionFetch {
	f.pollCalls++

	if f.onPoll != nil {
		f.onPoll()
	}

	if len(f.polls) > 0 {
		partitions := f.polls[0]
		f.polls = f.polls[1:]
		return partitions
	}

	return f.partitions
}

func (f *fakeKafkaClient) CommitRecords(
	_ context.Context,
	records ...*kgo.Record,
) error {
	f.callOrder = append(f.callOrder, "commit")

	if f.commitErr != nil {
		return f.commitErr
	}

	f.committed = append(f.committed, records...)
	return nil
}

func (f *fakeKafkaClient) AllowRebalance() {
	f.callOrder = append(f.callOrder, "allow-rebalance")
	f.allowCalls++
}

func (f *fakeKafkaClient) CloseAllowingRebalance() {
	f.closeCalls++
}

func (f *fakeKafkaClient) SetOffsets(
	offsets map[string]map[int32]kgo.EpochOffset,
) {
	f.callOrder = append(f.callOrder, "set-offsets")
	f.offsets = offsets
}

type fakeEventHandler struct {
	bodies     []string
	failOn     string
	handlerErr error
	failOnce   bool
	failedOnce bool
}

type concurrentEventHandler struct {
	active    atomic.Int32
	maxActive atomic.Int32
	calls     atomic.Int32
	started   chan struct{}
	release   chan struct{}
}

func (h *concurrentEventHandler) Handle(
	ctx context.Context,
	body string,
) error {
	active := h.active.Add(1)
	defer h.active.Add(-1)

	for {
		previous := h.maxActive.Load()
		if active <= previous || h.maxActive.CompareAndSwap(previous, active) {
			break
		}
	}

	h.calls.Add(1)
	h.started <- struct{}{}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-h.release:
		return nil
	}
}

func (f *fakeEventHandler) Handle(
	_ context.Context,
	body string,
) error {
	f.bodies = append(f.bodies, body)

	if body == f.failOn {
		if f.failOnce && f.failedOnce {
			return nil
		}

		if f.failOnce {
			f.failedOnce = true
		}

		return f.handlerErr
	}

	return nil
}

func newTestRecord(topic string, partition int32, offset int64, body string) *kgo.Record {
	return &kgo.Record{
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Value:     []byte(body),
	}
}

func kafkaMetricsOutput(t *testing.T, m *fluxionmetrics.Metrics) string {
	t.Helper()

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest("GET", "/metrics", nil)

	m.Handler().ServeHTTP(recorder, request)

	if recorder.Code != 200 {
		t.Fatalf("expected metrics status 200, got %d", recorder.Code)
	}

	return recorder.Body.String()
}

func TestProcessFetchesRecordsSuccessfulMetrics(t *testing.T) {
	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "events",
				partition: 0,
				records: []*kgo.Record{
					newTestRecord("events", 0, 10, "event-10"),
					newTestRecord("events", 0, 11, "event-11"),
				},
			},
		},
	}

	m := fluxionmetrics.New()
	consumer, err := newConsumer(client, &fakeEventHandler{})
	if err != nil {
		t.Fatal(err)
	}
	consumer.WithMetrics(m)

	if err := consumer.processFetches(context.Background(), client.partitions); err != nil {
		t.Fatalf("processFetches() error = %v", err)
	}

	got := kafkaMetricsOutput(t, m)

	expected := []string{
		`fluxion_events_received_total{transport="kafka"} 2`,
		`fluxion_events_processed_total{transport="kafka"} 2`,
		`fluxion_event_processing_duration_seconds_count{transport="kafka"} 2`,
		`fluxion_events_acked_total{transport="kafka"} 2`,
		`fluxion_workers_active{transport="kafka"} 0`,
	}

	for _, metric := range expected {
		if !strings.Contains(got, metric) {
			t.Errorf("expected metric %q in output:\n%s", metric, got)
		}
	}
}

func TestProcessFetchesRecordsFailureMetrics(t *testing.T) {
	handlerErr := errors.New("temporary processing failure")

	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "events",
				partition: 0,
				records: []*kgo.Record{
					newTestRecord("events", 0, 10, "success"),
					newTestRecord("events", 0, 11, "failure"),
					newTestRecord("events", 0, 12, "not-processed"),
				},
			},
		},
	}

	handler := &fakeEventHandler{
		failOn:     "failure",
		handlerErr: handlerErr,
	}

	m := fluxionmetrics.New()
	consumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}
	consumer.WithMetrics(m)

	err = consumer.processFetches(context.Background(), client.partitions)
	if !errors.Is(err, handlerErr) {
		t.Fatalf("processFetches() error = %v, want %v", err, handlerErr)
	}

	got := kafkaMetricsOutput(t, m)

	expected := []string{
		`fluxion_events_received_total{transport="kafka"} 3`,
		`fluxion_events_processed_total{transport="kafka"} 1`,
		`fluxion_events_failed_total{failure_kind="retryable",transport="kafka"} 1`,
		`fluxion_event_processing_duration_seconds_count{transport="kafka"} 2`,
		`fluxion_events_acked_total{transport="kafka"} 1`,
		`fluxion_workers_active{transport="kafka"} 0`,
	}

	for _, metric := range expected {
		if !strings.Contains(got, metric) {
			t.Errorf("expected metric %q in output:\n%s", metric, got)
		}
	}

	if strings.Contains(got, `fluxion_events_retried_total{failure_kind="retryable",transport="kafka"}`) {
		t.Errorf("Kafka should not record explicit retry scheduling:\n%s", got)
	}

	if len(handler.bodies) != 2 {
		t.Errorf("handled %d records, want 2", len(handler.bodies))
	}
}

func TestProcessFetchesRecordsDeferredMetrics(t *testing.T) {
	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "events",
				partition: 0,
				records: []*kgo.Record{
					newTestRecord("events", 0, 10, "deferred"),
				},
			},
		},
	}

	handler := &fakeEventHandler{
		failOn:     "deferred",
		handlerErr: coreconsumer.ErrDeferred,
	}

	m := fluxionmetrics.New()
	consumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}
	consumer.WithMetrics(m)

	err = consumer.processFetches(context.Background(), client.partitions)
	if !errors.Is(err, coreconsumer.ErrDeferred) {
		t.Fatalf("processFetches() error = %v, want %v", err, coreconsumer.ErrDeferred)
	}

	got := kafkaMetricsOutput(t, m)

	expected := []string{
		`fluxion_events_received_total{transport="kafka"} 1`,
		`fluxion_events_failed_total{failure_kind="deferred",transport="kafka"} 1`,
		`fluxion_events_deferred_total{transport="kafka"} 1`,
		`fluxion_event_processing_duration_seconds_count{transport="kafka"} 1`,
		`fluxion_workers_active{transport="kafka"} 0`,
	}

	for _, metric := range expected {
		if !strings.Contains(got, metric) {
			t.Errorf("expected metric %q in output:\n%s", metric, got)
		}
	}

	if strings.Contains(got, `fluxion_events_retried_total{failure_kind="deferred",transport="kafka"}`) {
		t.Errorf("Kafka should not record explicit retry scheduling:\n%s", got)
	}

	if strings.Contains(got, `fluxion_events_acked_total{transport="kafka"}`) {
		t.Errorf("failed record must not be acknowledged:\n%s", got)
	}
}

func TestProcessFetchesDoesNotRecordAckOnCommitFailure(t *testing.T) {
	commitErr := errors.New("Kafka commit failed")

	client := &fakeKafkaClient{
		commitErr: commitErr,
		partitions: []partitionFetch{
			{
				topic:     "events",
				partition: 0,
				records: []*kgo.Record{
					newTestRecord("events", 0, 10, "success"),
				},
			},
		},
	}

	m := fluxionmetrics.New()
	consumer, err := newConsumer(client, &fakeEventHandler{})
	if err != nil {
		t.Fatal(err)
	}
	consumer.WithMetrics(m)

	err = consumer.processFetches(context.Background(), client.partitions)
	if !errors.Is(err, commitErr) {
		t.Fatalf("processFetches() error = %v, want %v", err, commitErr)
	}

	got := kafkaMetricsOutput(t, m)

	if !strings.Contains(got, `fluxion_events_processed_total{transport="kafka"} 1`) {
		t.Errorf("expected processed metric after successful handling:\n%s", got)
	}

	if strings.Contains(got, `fluxion_events_acked_total{transport="kafka"}`) {
		t.Errorf("ACK metric must not be recorded after failed commit:\n%s", got)
	}
}

func TestProcessFetchesCommitsLastSuccessfulRecord(t *testing.T) {
	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "fluxion.events",
				partition: 0,
				records: []*kgo.Record{
					newTestRecord("fluxion.events", 0, 10, "event-10"),
					newTestRecord("fluxion.events", 0, 11, "event-11"),
				},
			},
		},
	}

	handler := &fakeEventHandler{}
	consumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}

	err = consumer.processFetches(context.Background(), client.partitions)
	if err != nil {
		t.Fatalf("processFetches() error = %v", err)
	}

	if len(handler.bodies) != 2 {
		t.Fatalf("processed %d records, want 2", len(handler.bodies))
	}

	if len(client.committed) != 1 {
		t.Fatalf("committed %d records, want 1", len(client.committed))
	}

	if got := client.committed[0].Offset; got != 11 {
		t.Errorf("committed offset = %d, want 11", got)
	}

	if client.allowCalls != 0 {
		t.Errorf("AllowRebalance() calls = %d, want 1", client.allowCalls)
	}
}

func TestProcessFetchesStopsPartitionAfterFailure(t *testing.T) {
	handlerErr := errors.New("processing failed")

	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "fluxion.events",
				partition: 0,
				records: []*kgo.Record{
					newTestRecord("fluxion.events", 0, 10, "event-10"),
					newTestRecord("fluxion.events", 0, 11, "event-11"),
					newTestRecord("fluxion.events", 0, 12, "event-12"),
				},
			},
		},
	}

	handler := &fakeEventHandler{
		failOn:     "event-11",
		handlerErr: handlerErr,
	}

	consumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}

	err = consumer.processFetches(context.Background(), client.partitions)
	if !errors.Is(err, handlerErr) {
		t.Fatalf("processFetches() error = %v, want %v", err, handlerErr)
	}

	if len(handler.bodies) != 2 {
		t.Fatalf("processed %d records, want 2", len(handler.bodies))
	}

	if len(client.committed) != 1 {
		t.Fatalf("committed %d records, want 1", len(client.committed))
	}

	if got := client.committed[0].Offset; got != 10 {
		t.Errorf("committed offset = %d, want 10", got)
	}

	if client.allowCalls != 0 {
		t.Errorf("AllowRebalance() calls = %d, want 1", client.allowCalls)
	}
}

func TestProcessFetchesMakesProgressAcrossPartitions(t *testing.T) {
	handlerErr := errors.New("processing failed")

	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "fluxion.events",
				partition: 0,
				records: []*kgo.Record{
					newTestRecord("fluxion.events", 0, 10, "fail"),
				},
			},
			{
				topic:     "fluxion.events",
				partition: 1,
				records: []*kgo.Record{
					newTestRecord("fluxion.events", 1, 20, "success"),
				},
			},
		},
	}

	handler := &fakeEventHandler{
		failOn:     "fail",
		handlerErr: handlerErr,
	}

	consumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}

	err = consumer.processFetches(context.Background(), client.partitions)
	if !errors.Is(err, handlerErr) {
		t.Fatalf("processFetches() error = %v, want %v", err, handlerErr)
	}

	if len(client.committed) != 1 {
		t.Fatalf("committed %d records, want 1", len(client.committed))
	}

	if got := client.committed[0].Partition; got != 1 {
		t.Errorf("committed partition = %d, want 1", got)
	}

	if client.allowCalls != 0 {
		t.Errorf("AllowRebalance() calls = %d, want 1", client.allowCalls)
	}
}

func TestProcessFetchesReleasesRebalanceAfterCommitFailure(t *testing.T) {
	commitErr := errors.New("commit failed")

	client := &fakeKafkaClient{
		commitErr: commitErr,
		partitions: []partitionFetch{
			{
				topic:     "fluxion.events",
				partition: 0,
				records: []*kgo.Record{
					newTestRecord("fluxion.events", 0, 10, "event-10"),
				},
			},
		},
	}

	consumer, err := newConsumer(client, &fakeEventHandler{})
	if err != nil {
		t.Fatal(err)
	}

	err = consumer.processFetches(context.Background(), client.partitions)
	if !errors.Is(err, commitErr) {
		t.Fatalf("processFetches() error = %v, want %v", err, commitErr)
	}

	if client.allowCalls != 0 {
		t.Errorf("AllowRebalance() calls = %d, want 1", client.allowCalls)
	}
}

func TestProcessFetchesSortsRecordsAcrossFetches(t *testing.T) {
	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "events",
				partition: 0,
				records: []*kgo.Record{
					{Topic: "events", Partition: 0, Offset: 12, Value: []byte("12")},
					{Topic: "events", Partition: 0, Offset: 10, Value: []byte("10")},
				},
			},
			{
				topic:     "events",
				partition: 0,
				records: []*kgo.Record{
					{Topic: "events", Partition: 0, Offset: 13, Value: []byte("13")},
					{Topic: "events", Partition: 0, Offset: 11, Value: []byte("11")},
				},
			},
		},
	}

	handler := &fakeEventHandler{}
	consumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}

	if err := consumer.processFetches(context.Background(), client.partitions); err != nil {
		t.Fatalf("processFetches() error = %v", err)
	}

	wantBodies := []string{"10", "11", "12", "13"}
	if !reflect.DeepEqual(handler.bodies, wantBodies) {
		t.Fatalf("handled bodies = %v, want %v", handler.bodies, wantBodies)
	}

	if len(client.committed) != 1 {
		t.Fatalf("committed records = %d, want 1", len(client.committed))
	}

	if got := client.committed[0].Offset; got != 13 {
		t.Fatalf("committed offset = %d, want 13", got)
	}
}

func TestRunRetriesDeferredEventUntilSuccessful(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	successful := newTestRecord(
		"fluxion.events",
		0,
		9,
		"successful",
	)

	deferred := newTestRecord(
		"fluxion.events",
		0,
		10,
		"deferred",
	)
	deferred.LeaderEpoch = 7

	client := &fakeKafkaClient{
		polls: [][]partitionFetch{
			{
				{
					topic:     "fluxion.events",
					partition: 0,
					records: []*kgo.Record{
						successful,
						deferred,
					},
				},
			},
			{
				{
					topic:     "fluxion.events",
					partition: 0,
					records: []*kgo.Record{
						deferred,
					},
				},
			},
		},
	}

	client.onPoll = func() {
		if client.pollCalls == 2 {
			cancel()
		}
	}

	handler := &fakeEventHandler{
		failOn:     "deferred",
		handlerErr: coreconsumer.ErrDeferred,
		failOnce:   true,
	}

	eventConsumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := eventConsumer.WithDeferredRetryDelay(0); err != nil {
		t.Fatal(err)
	}

	if err := eventConsumer.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	expectedBodies := []string{
		"successful",
		"deferred",
		"deferred",
	}

	if !reflect.DeepEqual(handler.bodies, expectedBodies) {
		t.Fatalf(
			"handled bodies = %v, want %v",
			handler.bodies,
			expectedBodies,
		)
	}

	if len(client.committed) != 2 {
		t.Fatalf(
			"committed records = %d, want 2",
			len(client.committed),
		)
	}

	if client.committed[0].Offset != 9 {
		t.Errorf(
			"first committed offset = %d, want 9",
			client.committed[0].Offset,
		)
	}

	if client.committed[1].Offset != 10 {
		t.Errorf(
			"second committed offset = %d, want 10",
			client.committed[1].Offset,
		)
	}

	offset, ok := client.offsets["fluxion.events"][0]
	if !ok {
		t.Fatal("deferred partition offset was not reset")
	}

	if offset.Offset != 10 {
		t.Errorf("reset offset = %d, want 10", offset.Offset)
	}

	if offset.Epoch != 7 {
		t.Errorf("leader epoch = %d, want 7", offset.Epoch)
	}

	expectedOrder := []string{
		"commit",
		"set-offsets",
		"allow-rebalance",
		"commit",
		"allow-rebalance",
	}

	if !reflect.DeepEqual(client.callOrder, expectedOrder) {
		t.Fatalf(
			"call order = %v, want %v",
			client.callOrder,
			expectedOrder,
		)
	}

	if client.allowCalls != 2 {
		t.Errorf(
			"AllowRebalance() calls = %d, want 2",
			client.allowCalls,
		)
	}
}

func TestProcessFetchesDoesNotCommitPastFailureAcrossFetches(t *testing.T) {
	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "events",
				partition: 0,
				records: []*kgo.Record{
					{Topic: "events", Partition: 0, Offset: 12, Value: []byte("12")},
				},
			},
			{
				topic:     "events",
				partition: 0,
				records: []*kgo.Record{
					{Topic: "events", Partition: 0, Offset: 10, Value: []byte("10")},
					{Topic: "events", Partition: 0, Offset: 11, Value: []byte("11")},
				},
			},
		},
	}

	handler := &fakeEventHandler{
		failOn:     "11",
		handlerErr: errors.New("processing failed"),
	}

	consumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}

	if err := consumer.processFetches(context.Background(), client.partitions); err == nil {
		t.Fatal("processFetches() error = nil, want processing error")
	}

	wantBodies := []string{"10", "11"}
	if !reflect.DeepEqual(handler.bodies, wantBodies) {
		t.Fatalf("handled bodies = %v, want %v", handler.bodies, wantBodies)
	}

	if len(client.committed) != 1 {
		t.Fatalf("committed records = %d, want 1", len(client.committed))
	}

	if got := client.committed[0].Offset; got != 10 {
		t.Fatalf("committed offset = %d, want 10", got)
	}
}

func TestRunReleasesRebalanceWhenContextIsCancelledAfterPoll(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "events",
				partition: 0,
				records: []*kgo.Record{
					{Topic: "events", Partition: 0, Offset: 10, Value: []byte("event")},
				},
			},
		},
		onPoll: cancel,
	}

	handler := &fakeEventHandler{}
	consumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}

	if err := consumer.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil on cancellation", err)
	}

	if client.allowCalls != 1 {
		t.Fatalf("AllowRebalance() calls = %d, want 1", client.allowCalls)
	}
}

func TestProcessFetchesWithoutRecordsDoesNotReleaseRebalance(t *testing.T) {
	client := &fakeKafkaClient{}

	consumer, err := newConsumer(client, &fakeEventHandler{})
	if err != nil {
		t.Fatal(err)
	}

	err = consumer.processFetches(context.Background(), nil)
	if err != nil {
		t.Fatalf("processFetches() error = %v", err)
	}

	if client.allowCalls != 0 {
		t.Errorf("AllowRebalance() calls = %d, want 0", client.allowCalls)
	}
}

func TestCloseClosesClient(t *testing.T) {
	client := &fakeKafkaClient{}

	consumer, err := newConsumer(client, &fakeEventHandler{})
	if err != nil {
		t.Fatal(err)
	}

	consumer.Close()

	if client.closeCalls != 1 {
		t.Errorf("CloseAllowingRebalance() calls = %d, want 1", client.closeCalls)
	}
}

func TestProcessFetchesProcessesPartitionsConcurrently(t *testing.T) {
	client := &fakeKafkaClient{
		partitions: []partitionFetch{
			{
				topic:     "fluxion.events",
				partition: 0,
				records: []*kgo.Record{
					newTestRecord("fluxion.events", 0, 10, "event-0"),
				},
			},
			{
				topic:     "fluxion.events",
				partition: 1,
				records: []*kgo.Record{
					newTestRecord("fluxion.events", 1, 20, "event-1"),
				},
			},
			{
				topic:     "fluxion.events",
				partition: 2,
				records: []*kgo.Record{
					newTestRecord("fluxion.events", 2, 30, "event-2"),
				},
			},
		},
	}

	handler := &concurrentEventHandler{
		started: make(chan struct{}, 3),
		release: make(chan struct{}),
	}

	consumer, err := newConsumer(client, handler)
	if err != nil {
		t.Fatal(err)
	}

	consumer, err = consumer.WithWorkers(2)
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)

	go func() {
		done <- consumer.processFetches(context.Background(), client.partitions)
	}()

	for i := 0; i < 2; i++ {
		select {
		case <-handler.started:
		case <-time.After(2 * time.Second):
			close(handler.release)
			t.Fatal("timed out waiting for concurrent partition processing")
		}
	}

	if got := handler.maxActive.Load(); got != 2 {
		close(handler.release)
		t.Fatalf("maximum concurrent handlers = %d, want 2", got)
	}

	close(handler.release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("processFetches() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for partition processing to finish")
	}

	if got := handler.calls.Load(); got != 3 {
		t.Errorf("processed records = %d, want 3", got)
	}

	if got := handler.maxActive.Load(); got != 2 {
		t.Errorf("maximum concurrent handlers = %d, want 2", got)
	}

	if got := len(client.committed); got != 3 {
		t.Errorf("committed records = %d, want 3", got)
	}

	if client.allowCalls != 0 {
		t.Errorf("AllowRebalance() calls = %d, want 1", client.allowCalls)
	}
}

func TestWithWorkersRejectsNonPositiveValues(t *testing.T) {
	client := &fakeKafkaClient{}

	consumer, err := newConsumer(client, &fakeEventHandler{})
	if err != nil {
		t.Fatal(err)
	}

	for _, workers := range []int{0, -1} {
		if _, err := consumer.WithWorkers(workers); err == nil {
			t.Errorf("WithWorkers(%d) expected an error", workers)
		}
	}
}
