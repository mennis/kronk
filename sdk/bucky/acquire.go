package bucky

import (
	"context"
	"errors"
	"fmt"

	"github.com/ardanlabs/kronk/sdk/bucky/model"
)

func (b *Bucky) acquireModel(ctx context.Context) (*model.Model, error) {
	// Bound only the admission wait. Once admitted, model processing continues
	// under the caller's original context.
	admissionCtx, cancel := context.WithTimeoutCause(ctx, b.cfg.AdmissionTimeout, ErrAdmissionTimeout)
	defer cancel()

	if err := b.beginStream(admissionCtx); err != nil {
		return nil, err
	}

	select {
	case <-admissionCtx.Done():
		b.activeStreams.Add(-1)
		return nil, admissionError(admissionCtx)

	case b.admissionCh <- struct{}{}:
	}

	// Both cases can be ready, and select picks either.
	if admissionCtx.Err() != nil {
		b.releaseModel()
		return nil, admissionError(admissionCtx)
	}

	return b.model, nil
}

// beginStream marks a request active so Unload waits for it. While an Unload
// is draining the model, it waits for the outcome.
func (b *Bucky) beginStream(ctx context.Context) error {
	for {
		b.shutdown.Lock()
		if b.shutdownFlag {
			b.shutdown.Unlock()
			return fmt.Errorf("acquire-model: whisper has been unloaded")
		}
		draining := b.draining
		if draining == nil {
			b.activeStreams.Add(1)
			b.shutdown.Unlock()
			return nil
		}
		b.shutdown.Unlock()

		select {
		case <-draining:
		case <-ctx.Done():
			return admissionError(ctx)
		}
	}
}

// admissionError separates the admission timeout from the caller's own
// cancellation or deadline.
func admissionError(ctx context.Context) error {
	if cause := context.Cause(ctx); errors.Is(cause, ErrAdmissionTimeout) {
		return cause
	}
	return ctx.Err()
}

func (b *Bucky) releaseModel() {
	<-b.admissionCh
	b.activeStreams.Add(-1)
}
