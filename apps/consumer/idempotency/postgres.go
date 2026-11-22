package idempotency

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultPostgresLeaseDuration = 30 * time.Second
	maxClaimAttempts             = 3
)

type PostgresStore struct {
	pool          *pgxpool.Pool
	leaseDuration time.Duration
}

func NewPostgresStore(
	pool *pgxpool.Pool,
	leaseDuration time.Duration,
) (*PostgresStore, error) {
	if pool == nil {
		return nil, fmt.Errorf("postgres connection pool must not be nil")
	}

	if leaseDuration <= 0 {
		leaseDuration = defaultPostgresLeaseDuration
	}

	return &PostgresStore{
		pool:          pool,
		leaseDuration: leaseDuration,
	}, nil
}

func (s *PostgresStore) TryStart(
	ctx context.Context,
	eventID string,
) (Claim, error) {
	if err := ctx.Err(); err != nil {
		return Claim{}, err
	}

	if eventID == "" {
		return Claim{}, fmt.Errorf("event ID must not be empty")
	}

	token, err := newClaimToken()
	if err != nil {
		return Claim{}, err
	}

	leaseMilliseconds := s.leaseDuration.Milliseconds()
	if leaseMilliseconds < 1 {
		leaseMilliseconds = 1
	}

	const acquireQuery = `
		INSERT INTO event_idempotency (
			event_id,
			status,
			claim_token,
			lease_until,
			attempt_count,
			created_at,
			updated_at
		)
		VALUES (
			$1,
			'PROCESSING',
			$2,
			NOW() + ($3 * INTERVAL '1 millisecond'),
			1,
			NOW(),
			NOW()
		)
		ON CONFLICT (event_id) DO UPDATE
		SET
			status = 'PROCESSING',
			claim_token = EXCLUDED.claim_token,
			lease_until = EXCLUDED.lease_until,
			attempt_count = event_idempotency.attempt_count + 1,
			updated_at = NOW(),
			completed_at = NULL,
			last_error = NULL
		WHERE
			event_idempotency.status = 'PROCESSING'
			AND event_idempotency.lease_until <= NOW()
		RETURNING event_id
	`

	const statusQuery = `
		SELECT status
		FROM event_idempotency
		WHERE event_id = $1
	`

	for attempt := 0; attempt < maxClaimAttempts; attempt++ {
		var acquiredEventID string

		err := s.pool.QueryRow(
			ctx,
			acquireQuery,
			eventID,
			token,
			leaseMilliseconds,
		).Scan(&acquiredEventID)

		if err == nil {
			return Claim{
				Status: Started,
				Token:  token,
			}, nil
		}

		if !errors.Is(err, pgx.ErrNoRows) {
			return Claim{}, fmt.Errorf("acquire idempotency claim: %w", err)
		}

		var status string

		err = s.pool.QueryRow(
			ctx,
			statusQuery,
			eventID,
		).Scan(&status)

		if errors.Is(err, pgx.ErrNoRows) {
			// The row may have been released between the
			// acquisition attempt and this lookup.
			continue
		}

		if err != nil {
			return Claim{}, fmt.Errorf("read idempotency status: %w", err)
		}

		switch status {
		case "COMPLETED":
			return Claim{Status: AlreadyCompleted}, nil

		case "PROCESSING":
			return Claim{Status: AlreadyProcessing}, nil

		default:
			return Claim{}, fmt.Errorf(
				"unexpected idempotency status %q for event %q",
				status,
				eventID,
			)
		}
	}

	return Claim{}, fmt.Errorf(
		"could not acquire or inspect claim for event %q after %d attempts",
		eventID,
		maxClaimAttempts,
	)
}

func (s *PostgresStore) MarkCompleted(
	ctx context.Context,
	eventID string,
	token string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	const query = `
		UPDATE event_idempotency
		SET
			status = 'COMPLETED',
			claim_token = NULL,
			lease_until = NULL,
			completed_at = NOW(),
			updated_at = NOW(),
			last_error = NULL
		WHERE
			event_id = $1
			AND status = 'PROCESSING'
			AND claim_token = $2
			AND lease_until > NOW()
	`

	result, err := s.pool.Exec(ctx, query, eventID, token)
	if err != nil {
		return fmt.Errorf("mark event completed: %w", err)
	}

	if result.RowsAffected() != 1 {
		return ErrStaleClaim
	}

	return nil
}

func (s *PostgresStore) Release(
	ctx context.Context,
	eventID string,
	token string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	const query = `
		DELETE FROM event_idempotency
		WHERE
			event_id = $1
			AND status = 'PROCESSING'
			AND claim_token = $2
			AND lease_until > NOW()
	`

	result, err := s.pool.Exec(ctx, query, eventID, token)
	if err != nil {
		return fmt.Errorf("release event claim: %w", err)
	}

	if result.RowsAffected() != 1 {
		return ErrStaleClaim
	}

	return nil
}

var _ Store = (*PostgresStore)(nil)

func (s *PostgresStore) Renew(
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

	tag, err := s.pool.Exec(
		ctx,
		`
        UPDATE event_idempotency
        SET lease_until = NOW() + ($3 * INTERVAL '1 millisecond')
        WHERE event_id = $1
          AND status = 'PROCESSING'
          AND claim_token = $2
          AND lease_until > NOW()
        `,
		eventID,
		token,
		s.leaseDuration.Milliseconds(),
	)
	if err != nil {
		return fmt.Errorf("renew idempotency claim: %w", err)
	}

	if tag.RowsAffected() != 1 {
		return ErrStaleClaim
	}

	return nil
}

func (s *PostgresStore) LeaseDuration() time.Duration {
	return s.leaseDuration
}
