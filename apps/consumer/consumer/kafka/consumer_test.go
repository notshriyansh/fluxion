package kafka

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeKafkaClient struct {
	partitions []partitionFetch
	committed  []*kgo.Record
	commitErr  error
	allowCalls int
	closeCalls int
	onPoll     func()
}

func (f *fakeKafkaClient) PollRecords(
	ctx context.Context,
	maxPollRecords int,
) []partitionFetch {
	if f.onPoll != nil {
		f.onPoll()
	}

	return f.partitions
}

func (f *fakeKafkaClient) CommitRecords(
	_ context.Context,
	records ...*kgo.Record,
) error {
	if f.commitErr != nil {
		return f.commitErr
	}

	f.committed = append(f.committed, records...)
	return nil
}

func (f *fakeKafkaClient) AllowRebalance() {
	f.allowCalls++
}

func (f *fakeKafkaClient) CloseAllowingRebalance() {
	f.closeCalls++
}

type fakeEventHandler struct {
	bodies     []string
	failOn     string
	handlerErr error
}

func (f *fakeEventHandler) Handle(
	_ context.Context,
	body string,
) error {
	f.bodies = append(f.bodies, body)

	if body == f.failOn {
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

	if client.allowCalls != 1 {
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

	if client.allowCalls != 1 {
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

	if client.allowCalls != 1 {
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

	if client.allowCalls != 1 {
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
