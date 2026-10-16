package idempotency

import (
	"context"
	"errors"
)

type StartResult int

const (
	Started StartResult = iota
	AlreadyCompleted
	AlreadyProcessing
)

var ErrStaleClaim = errors.New("claim is stale or no longer owned")

type Claim struct {
	Status StartResult
	Token  string
}

type Store interface {
	TryStart(ctx context.Context, eventID string) (Claim, error)
	MarkCompleted(ctx context.Context, eventID, token string) error
	Release(ctx context.Context, eventID, token string) error
}
