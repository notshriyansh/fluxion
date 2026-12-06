package consumer

import (
	"errors"
	"fmt"
)

type FailureKind uint8

const (
	FailureNone FailureKind = iota
	FailureRetryable
	FailurePermanent
	FailureDeferred
)

var ErrDeferred = errors.New("event already processing")

type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string {
	return e.Err.Error()
}

func (e *PermanentError) Unwrap() error {
	return e.Err
}

func Permanent(err error) error {
	if err == nil {
		return nil
	}

	return &PermanentError{Err: err}
}

func ClassifyFailure(err error) FailureKind {
	if err == nil {
		return FailureNone
	}

	if errors.Is(err, ErrDeferred) {
		return FailureDeferred
	}

	var permanentErr *PermanentError
	if errors.As(err, &permanentErr) {
		return FailurePermanent
	}

	return FailureRetryable
}

func deferredError(eventID string) error {
	return fmt.Errorf("%w: event_id=%s", ErrDeferred, eventID)
}

func (kind FailureKind) String() string {
    switch kind {
    case FailureRetryable:
        return "retryable"
    case FailurePermanent:
        return "permanent"
    case FailureDeferred:
        return "deferred"
    default:
        return "unknown"
    }
}
