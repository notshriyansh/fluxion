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

type EventProcessor struct {
	processingDelay time.Duration
	logEvents       bool
}

func NewEventProcessor() *EventProcessor {
	return NewEventProcessorWithOptions(500*time.Millisecond, true)
}

func NewEventProcessorWithOptions(
	processingDelay time.Duration,
	logEvents bool,
) *EventProcessor {
	return &EventProcessor{
		processingDelay: processingDelay,
		logEvents:       logEvents,
	}
}

func (p *EventProcessor) Process(
	ctx context.Context,
	event Event,
) error {
	if p.logEvents {
		fmt.Printf(
			"processing event_id=%s event=%s user=%s\n",
			event.ID,
			event.Event,
			event.UserID,
		)
	}

	if p.processingDelay > 0 {
		timer := time.NewTimer(p.processingDelay)
		defer timer.Stop()

		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-timer.C:
		}
	}

	if event.Event == "failure.test" {
		return fmt.Errorf("simulated processing failure")
	}

	if p.logEvents {
		fmt.Printf(
			"finished event_id=%s event=%s user=%s\n",
			event.ID,
			event.Event,
			event.UserID,
		)
	}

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
