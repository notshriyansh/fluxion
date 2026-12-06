package consumer

import (
	"errors"
	"fmt"
	"testing"
)

func TestClassifyFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want FailureKind
	}{
		{
			name: "nil error",
			err:  nil,
			want: FailureNone,
		},
		{
			name: "permanent error",
			err:  Permanent(errors.New("invalid event")),
			want: FailurePermanent,
		},
		{
			name: "wrapped permanent error",
			err:  fmt.Errorf("handler failed: %w", Permanent(errors.New("invalid event"))),
			want: FailurePermanent,
		},
		{
			name: "deferred error",
			err:  deferredError("evt_123"),
			want: FailureDeferred,
		},
		{
			name: "wrapped deferred error",
			err:  fmt.Errorf("handler failed: %w", deferredError("evt_123")),
			want: FailureDeferred,
		},
		{
			name: "unknown error defaults to retryable",
			err:  errors.New("temporary database failure"),
			want: FailureRetryable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ClassifyFailure(tt.err); got != tt.want {
				t.Fatalf("ClassifyFailure() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDeferredErrorPreservesEventContext(t *testing.T) {
	err := deferredError("evt_123")

	if !errors.Is(err, ErrDeferred) {
		t.Fatal("expected deferred error to match ErrDeferred")
	}

	if got := err.Error(); got != "event already processing: event_id=evt_123" {
		t.Fatalf("unexpected error message: %s", got)
	}
}
