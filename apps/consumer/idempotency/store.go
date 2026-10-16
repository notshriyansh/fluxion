package idempotency

import "context"

type StartResult int

const (
	Started StartResult = iota
	AlreadyCompleted
	AlreadyProcessing
)

type Store interface {
	TryStart(ctx context.Context, eventID string) (StartResult, error)
	MarkCompleted(ctx context.Context, eventID string) error
	Release(ctx context.Context, eventID string) error
}
