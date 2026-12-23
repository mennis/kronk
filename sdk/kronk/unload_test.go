package kronk

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ardanlabs/kronk/sdk/kronk/model"
)

func TestUnloadRetryAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		krn := Kronk{
			cfg:         model.NewConfig(model.WithAdmissionTimeout(time.Second)),
			admissionCh: make(chan struct{}, 1),
		}
		ctx := t.Context()
		if _, err := krn.acquireAdmission(ctx); err != nil {
			t.Fatalf("admission before unload: %v", err)
		}
		krn.releaseAdmission()

		checkClosed := func() {
			t.Helper()
			if _, err := krn.acquireAdmission(ctx); err == nil {
				krn.releaseAdmission()
				t.Error("admitted a request after shutdown started")
			} else if errors.Is(err, ErrAdmissionTimeout) {
				t.Error("admission waited for capacity instead of rejecting the request")
			}
		}

		// Once engine shutdown starts, only cleanup can be retried.
		for attempt := range 2 {
			deadline, cancel := context.WithTimeout(ctx, time.Second)
			err := krn.unload(deadline, func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			})
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("attempt %d: got %v, want deadline exceeded", attempt+1, err)
			}
			checkClosed()
		}

		// Hold the retry inside model cleanup while another caller tries to unload.
		var calls int
		finish := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			result <- krn.unload(ctx, func(ctx context.Context) error {
				calls++
				<-finish
				return ctx.Err()
			})
		}()
		synctest.Wait()
		checkClosed()

		unexpected := func(context.Context) error {
			t.Error("started a duplicate model unload")
			return nil
		}
		if err := krn.unload(ctx, unexpected); err == nil {
			t.Error("concurrent unload succeeded")
		}
		close(finish)
		if err := <-result; err != nil {
			t.Fatalf("retry with fresh context: %v", err)
		}
		if calls != 1 {
			t.Errorf("retry cleanup calls: got %d, want 1", calls)
		}
		if err := krn.unload(ctx, unexpected); err == nil {
			t.Error("accepted a second unload after success")
		}
		checkClosed()
	})
}

func TestUnloadCanceledWhileActive(t *testing.T) {
	krn := Kronk{
		cfg:         model.NewConfig(model.WithAdmissionTimeout(time.Second)),
		admissionCh: make(chan struct{}, 1),
	}
	if _, err := krn.acquireAdmission(t.Context()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := krn.Unload(ctx)
	krn.releaseAdmission()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Unload: got %v, want context canceled", err)
	}

	// The engine never started shutting down, so the handle is still usable.
	if _, err := krn.acquireAdmission(t.Context()); err != nil {
		t.Fatalf("admission after canceled wait: %v", err)
	}
	krn.releaseAdmission()
}

func TestUnloadWaitKeepsAdmissionCancellable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		krn := &Kronk{cfg: model.NewConfig(model.WithAdmissionTimeout(time.Minute)), admissionCh: make(chan struct{}, 1)}
		krn.activeStreams.Store(1)

		unloadErr := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			unloadErr <- krn.unload(ctx, func(context.Context) error { return nil })
		}()
		synctest.Wait()

		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if _, err := krn.acquireAdmission(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("acquireAdmission during unload: got %v, want context.DeadlineExceeded", err)
		}
		if got := time.Since(start); got != 50*time.Millisecond {
			t.Errorf("acquireAdmission wait: got %v, want 50ms", got)
		}

		// A request held by an unload that times out proceeds.
		if _, err := krn.acquireAdmission(t.Context()); err != nil {
			t.Errorf("acquireAdmission after unload timeout: %v", err)
		} else {
			krn.releaseAdmission()
		}
		if err := <-unloadErr; !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("unload: got %v, want context.DeadlineExceeded", err)
		}
		if got := krn.activeStreams.Load(); got != 1 {
			t.Errorf("active streams: got %d, want 1", got)
		}
	})
}

func TestAdmissionRejectsExpiredContext(t *testing.T) {
	krn := &Kronk{cfg: model.NewConfig(model.WithAdmissionTimeout(time.Minute)), admissionCh: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	// The permit is free, so an unchecked select admits about half of these.
	for range 100 {
		if _, err := krn.acquireAdmission(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("acquireAdmission: got %v, want context.Canceled", err)
		}
	}
	if got, held := krn.activeStreams.Load(), len(krn.admissionCh); got != 0 || held != 0 {
		t.Errorf("after rejection: got %d active and %d permits, want none", got, held)
	}
}

func TestAdmissionAfterUnload(t *testing.T) {
	krn := &Kronk{cfg: model.NewConfig(model.WithAdmissionTimeout(time.Minute)), admissionCh: make(chan struct{}, 1)}
	krn.state = modelUnloaded

	if _, err := krn.acquireAdmission(t.Context()); !errors.Is(err, ErrUnloaded) {
		t.Errorf("acquireAdmission: got %v, want ErrUnloaded", err)
	}
}

func TestReadyFollowsUnload(t *testing.T) {
	krn := &Kronk{model: &model.Model{}}
	if !krn.Ready() {
		t.Error("loaded: got not ready, want ready")
	}

	if err := krn.unload(t.Context(), func(context.Context) error {
		if krn.Ready() {
			t.Error("unloading: got ready, want not ready")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if krn.Ready() {
		t.Error("unloaded: got ready, want not ready")
	}
}
