package idempotency

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

const defaultLeaseDuration = 30 * time.Second

type memoryEntry struct {
	status     StartResult
	token      string
	leaseUntil time.Time
}

type MemoryStore struct {
	mu            sync.Mutex
	states        map[string]memoryEntry
	leaseDuration time.Duration
}

func NewMemoryStore(leaseDurations ...time.Duration) *MemoryStore {
	leaseDuration := defaultLeaseDuration
	if len(leaseDurations) > 0 && leaseDurations[0] > 0 {
		leaseDuration = leaseDurations[0]
	}

	return &MemoryStore{
		states:        make(map[string]memoryEntry),
		leaseDuration: leaseDuration,
	}
}

func newClaimToken() (string, error) {
	var tokenBytes [32]byte
	if _, err := rand.Read(tokenBytes[:]); err != nil {
		return "", fmt.Errorf("generate claim token: %w", err)
	}

	return hex.EncodeToString(tokenBytes[:]), nil
}

func (s *MemoryStore) TryStart(
	ctx context.Context,
	eventID string,
) (Claim, error) {
	if err := ctx.Err(); err != nil {
		return Claim{}, err
	}
	if eventID == "" {
		return Claim{}, fmt.Errorf("event ID must not be empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()

	if entry, exists := s.states[eventID]; exists {
		if entry.status == AlreadyCompleted {
			return Claim{Status: AlreadyCompleted}, nil
		}

		if entry.status == AlreadyProcessing && now.Before(entry.leaseUntil) {
			return Claim{Status: AlreadyProcessing}, nil
		}
	}

	token, err := newClaimToken()
	if err != nil {
		return Claim{}, err
	}

	s.states[eventID] = memoryEntry{
		status:     AlreadyProcessing,
		token:      token,
		leaseUntil: now.Add(s.leaseDuration),
	}

	return Claim{
		Status: Started,
		Token:  token,
	}, nil
}

func (s *MemoryStore) MarkCompleted(
	ctx context.Context,
	eventID string,
	token string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.states[eventID]
	if !exists ||
		entry.status != AlreadyProcessing ||
		entry.token != token ||
		!time.Now().Before(entry.leaseUntil) {
		return ErrStaleClaim
	}

	s.states[eventID] = memoryEntry{
		status: AlreadyCompleted,
	}

	return nil
}

func (s *MemoryStore) Release(
	ctx context.Context,
	eventID string,
	token string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.states[eventID]
	if !exists ||
		entry.status != AlreadyProcessing ||
		entry.token != token ||
		!time.Now().Before(entry.leaseUntil) {
		return ErrStaleClaim
	}

	delete(s.states, eventID)
	return nil
}

func (s *MemoryStore) Renew(
	ctx context.Context,
	eventID string,
	token string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if eventID == "" || token == "" {
		return ErrStaleClaim
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.states[eventID]
	now := time.Now()

	if !exists ||
		entry.status != AlreadyProcessing ||
		entry.token != token ||
		!now.Before(entry.leaseUntil) {
		return ErrStaleClaim
	}

	entry.leaseUntil = now.Add(s.leaseDuration)
	s.states[eventID] = entry

	return nil
}

func (s *MemoryStore) LeaseDuration() time.Duration {
	return s.leaseDuration
}
