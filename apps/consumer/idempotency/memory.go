package idempotency

import (
	"context"
	"sync"
)

type MemoryStore struct {
	mu     sync.Mutex
	states map[string]StartResult
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		states: make(map[string]StartResult),
	}
}

func (s *MemoryStore) TryStart(
	ctx context.Context,
	eventID string,
) (StartResult, error) {
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	default:
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch s.states[eventID] {
	case AlreadyCompleted:
		return AlreadyCompleted, nil

	case AlreadyProcessing:
		return AlreadyProcessing, nil

	default:
		s.states[eventID] = AlreadyProcessing
		return Started, nil
	}
}

func (s *MemoryStore) MarkCompleted(
	ctx context.Context,
	eventID string,
) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.states[eventID] = AlreadyCompleted

	return nil
}

func (s *MemoryStore) Release(
	ctx context.Context,
	eventID string,
) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.states[eventID] == AlreadyProcessing {
		delete(s.states, eventID)
	}

	return nil
}
