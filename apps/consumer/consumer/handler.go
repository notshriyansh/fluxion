package consumer

import (
	"context"
	"fmt"
	"time"

	"github.com/notshriyansh/fluxion/consumer/idempotency"
	"github.com/notshriyansh/fluxion/consumer/processor"
)

type Handler struct {
	processor   processor.Processor
	idempotency idempotency.Store
}

func NewHandler(
	eventProcessor processor.Processor,
	idempotencyStore idempotency.Store,
) *Handler {
	return &Handler{
		processor:   eventProcessor,
		idempotency: idempotencyStore,
	}
}

func (h *Handler) Handle(ctx context.Context, body string) error {
	event, err := processor.DecodeEvent(body)
	if err != nil {
		return err
	}

	claim, err := h.idempotency.TryStart(ctx, event.ID)
	if err != nil {
		return fmt.Errorf("check idempotency: %w", err)
	}

	switch claim.Status {
	case idempotency.AlreadyCompleted:
		return nil

	case idempotency.AlreadyProcessing:
		return fmt.Errorf("event already processing: event_id=%s", event.ID)

	case idempotency.Started:
		err = h.processWithHeartbeat(ctx, event, claim)

		if err != nil {
			if releaseErr := h.idempotency.Release(
				ctx,
				event.ID,
				claim.Token,
			); releaseErr != nil {
				return fmt.Errorf(
					"%w; release idempotency claim: %v",
					err,
					releaseErr,
				)
			}

			return err
		}

		// Processing may already have produced side effects.
		// Do not release the claim if completion recording fails.
		if err := h.idempotency.MarkCompleted(
			ctx,
			event.ID,
			claim.Token,
		); err != nil {
			return err
		}

		return nil

	default:
		return fmt.Errorf(
			"unexpected idempotency result: %d",
			claim.Status,
		)
	}
}

func (h *Handler) processWithHeartbeat(
	ctx context.Context,
	event processor.Event,
	claim idempotency.Claim,
) error {
	interval := h.idempotency.LeaseDuration() / 3
	if interval <= 0 {
		return fmt.Errorf("invalid idempotency lease duration")
	}

	processCtx, cancelProcess := context.WithCancel(ctx)
	defer cancelProcess()

	stopHeartbeat := make(chan struct{})
	heartbeatDone := make(chan struct{})
	renewErr := make(chan error, 1)

	go func() {
		defer close(heartbeatDone)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-stopHeartbeat:
				return
			case <-ticker.C:
				if err := h.idempotency.Renew(
					ctx,
					event.ID,
					claim.Token,
				); err != nil {
					renewErr <- fmt.Errorf(
						"renew idempotency claim: %w",
						err,
					)
					cancelProcess()
					return
				}
			}
		}
	}()

	processErr := h.processor.Process(processCtx, event)

	close(stopHeartbeat)
	<-heartbeatDone

	select {
	case err := <-renewErr:
		if processErr != nil {
			return fmt.Errorf(
				"%w (processor also returned: %v)",
				err,
				processErr,
			)
		}
		return err
	default:
		return processErr
	}
}
