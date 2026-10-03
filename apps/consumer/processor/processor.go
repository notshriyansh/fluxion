package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

type Event struct {
	ID     string `json:"id"`
	Event  string `json:"event"`
	UserID string `json:"userId"`
}

type Processor interface {
	Process(ctx context.Context, event Event) error
}

type EventProcessor struct{}

func NewEventProcessor() *EventProcessor {
	return &EventProcessor{}
}

func (p *EventProcessor) Process(
	ctx context.Context,
	event Event,
) error {
	fmt.Printf(
		"processing event_id=%s event=%s user=%s\n",
		event.ID,
		event.Event,
		event.UserID,
	)

	select {
	case <-ctx.Done():
		return ctx.Err()

	case <-time.After(500 * time.Millisecond):
	}

	if event.Event == "failure.test" {
		return fmt.Errorf("simulated processing failure")
	}

	fmt.Printf(
		"finished event_id=%s event=%s user=%s\n",
		event.ID,
		event.Event,
		event.UserID,
	)

	return nil
}

func DecodeEvent(body string) (Event, error) {
	var event Event

	if err := json.Unmarshal([]byte(body), &event); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}

	if event.ID == "" {
		return Event{}, fmt.Errorf("event id is required")
	}

	if event.Event == "" {
		return Event{}, fmt.Errorf("event type is required")
	}

	if event.UserID == "" {
		return Event{}, fmt.Errorf("userId is required")
	}

	return event, nil
}
