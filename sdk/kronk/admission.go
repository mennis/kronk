package kronk

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ardanlabs/kronk/sdk/kronk/model"
)

// ErrAdmissionTimeout indicates that a request could not obtain an admission
// permit within the configured admission timeout.
var ErrAdmissionTimeout = errors.New("admission timeout")

// ErrUnloaded indicates that the model was unloaded before the request was
// admitted. The request had no effect, so it is safe to acquire the model
// again and retry.
var ErrUnloaded = errors.New("kronk has been unloaded")

func (krn *Kronk) acquireAdmission(ctx context.Context) (*model.Model, error) {
	started := time.Now()
	if krn.cfg.Log != nil {
		krn.cfg.Log(ctx, "request-lifecycle",
			"stage", 1,
			"stage_name", "admit-request",
			"status", "started",
			"capacity", cap(krn.admissionCh),
			"admitted", len(krn.admissionCh),
		)
	}

	// Bound only the admission wait. Once admitted, model processing continues
	// under the caller's original context.
	admissionCtx, cancel := context.WithTimeoutCause(ctx, krn.cfg.AdmissionTimeout(), ErrAdmissionTimeout)
	defer cancel()

	if err := krn.admit(admissionCtx); err != nil {
		if krn.cfg.Log != nil {
			status := "error"
			switch {
			case errors.Is(err, ErrAdmissionTimeout), errors.Is(err, context.DeadlineExceeded):
				status = "timeout"
			case errors.Is(err, context.Canceled):
				status = "cancel"
			}
			krn.cfg.Log(ctx, "request-lifecycle",
				"stage", 1,
				"stage_name", "admit-request",
				"status", status,
				"elapsed", time.Since(started).String(),
				"capacity", cap(krn.admissionCh),
				"admitted", len(krn.admissionCh),
				"err", err,
			)
		}
		return nil, err
	}

	if krn.cfg.Log != nil {
		krn.cfg.Log(ctx, "request-lifecycle",
			"stage", 1,
			"stage_name", "admit-request",
			"status", "complete",
			"elapsed", time.Since(started).String(),
			"capacity", cap(krn.admissionCh),
			"admitted", len(krn.admissionCh),
		)
	}

	return krn.model, nil
}

// admit counts the request as active, then takes a permit. On error it holds
// neither.
func (krn *Kronk) admit(ctx context.Context) error {
	if err := krn.beginStream(ctx); err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		krn.activeStreams.Add(-1)
		return admissionError(ctx)

	case krn.admissionCh <- struct{}{}:
	}

	// Both cases can be ready, and select picks either.
	if ctx.Err() != nil {
		krn.releaseAdmission()
		return admissionError(ctx)
	}

	return nil
}

// beginStream marks a request active so Unload waits for it. While an Unload
// is draining the model, it waits for the outcome.
func (krn *Kronk) beginStream(ctx context.Context) error {
	for {
		krn.shutdown.Lock()
		if krn.state != modelReady {
			krn.shutdown.Unlock()
			return fmt.Errorf("acquire-admission: %w", ErrUnloaded)
		}
		draining := krn.draining
		if draining == nil {
			krn.activeStreams.Add(1)
			krn.shutdown.Unlock()
			return nil
		}
		krn.shutdown.Unlock()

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

func (krn *Kronk) releaseAdmission() {
	<-krn.admissionCh
	krn.activeStreams.Add(-1)
}
