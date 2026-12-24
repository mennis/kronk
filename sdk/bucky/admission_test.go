package bucky

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ardanlabs/kronk/sdk/bucky/model"
)

func TestAcquireModelCallerCancellation(t *testing.T) {
	b := Bucky{
		cfg:         model.NewConfig(model.WithAdmissionTimeout(time.Hour)),
		admissionCh: make(chan struct{}, 1),
	}
	b.admissionCh <- struct{}{}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := b.acquireModel(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("acquireModel: got error %v, want %v", err, context.Canceled)
	}
	if active := b.ActiveStreams(); active != 0 {
		t.Errorf("ActiveStreams: got %d, want 0", active)
	}
}

func TestAcquireModelAdmissionTimeout(t *testing.T) {
	b := Bucky{
		cfg:         model.NewConfig(model.WithAdmissionTimeout(time.Millisecond)),
		admissionCh: make(chan struct{}, 1),
	}
	b.admissionCh <- struct{}{}

	_, err := b.acquireModel(t.Context())
	if !errors.Is(err, ErrAdmissionTimeout) {
		t.Fatalf("acquireModel: got error %v, want %v", err, ErrAdmissionTimeout)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("acquireModel: got context deadline for admission timeout: %v", err)
	}
	if active := b.ActiveStreams(); active != 0 {
		t.Errorf("ActiveStreams: got %d, want 0", active)
	}
}

func TestAcquireModelCallerDeadline(t *testing.T) {
	b := Bucky{
		cfg:         model.NewConfig(model.WithAdmissionTimeout(time.Hour)),
		admissionCh: make(chan struct{}, 1),
	}
	b.admissionCh <- struct{}{}

	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()

	_, err := b.acquireModel(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("acquireModel: got error %v, want %v", err, context.DeadlineExceeded)
	}
	if errors.Is(err, ErrAdmissionTimeout) {
		t.Fatalf("acquireModel: got admission timeout for caller deadline: %v", err)
	}
	if active := b.ActiveStreams(); active != 0 {
		t.Errorf("ActiveStreams: got %d, want 0", active)
	}
}

func TestAcquireModelAdmissionTimeoutIsLocal(t *testing.T) {
	b := Bucky{
		cfg:         model.NewConfig(model.WithAdmissionTimeout(time.Hour)),
		admissionCh: make(chan struct{}, 1),
	}

	ctx := t.Context()
	if _, err := b.acquireModel(ctx); err != nil {
		t.Fatalf("acquireModel: %v", err)
	}
	defer b.releaseModel()

	if err := ctx.Err(); err != nil {
		t.Errorf("caller context after admission: got %v, want nil", err)
	}
}

func TestAcquireModelQueueDepth(t *testing.T) {
	b := Bucky{
		cfg:         model.NewConfig(model.WithAdmissionTimeout(time.Millisecond)),
		admissionCh: make(chan struct{}, 2),
	}
	b.admissionCh <- struct{}{}

	if _, err := b.acquireModel(t.Context()); err != nil {
		t.Fatalf("acquireModel queued call: %v", err)
	}
	if admitted := len(b.admissionCh); admitted != 2 {
		t.Fatalf("admitted calls: got %d, want 2", admitted)
	}

	_, err := b.acquireModel(t.Context())
	if !errors.Is(err, ErrAdmissionTimeout) {
		t.Fatalf("acquireModel beyond queue: got error %v, want %v", err, ErrAdmissionTimeout)
	}

	b.releaseModel()
	<-b.admissionCh
	if active := b.ActiveStreams(); active != 0 {
		t.Errorf("ActiveStreams: got %d, want 0", active)
	}
}

func TestUnloadWaitKeepsAdmissionCancellable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &Bucky{cfg: model.Config{AdmissionTimeout: time.Minute}, admissionCh: make(chan struct{}, 1)}
		b.activeStreams.Store(1)

		unloadErr := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			unloadErr <- b.Unload(ctx)
		}()
		synctest.Wait()

		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if _, err := b.acquireModel(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("acquireModel during unload: got %v, want context.DeadlineExceeded", err)
		}
		if got := time.Since(start); got != 50*time.Millisecond {
			t.Errorf("acquireModel wait: got %v, want 50ms", got)
		}

		// A request held by an unload that times out proceeds.
		if _, err := b.acquireModel(t.Context()); err != nil {
			t.Errorf("acquireModel after unload timeout: %v", err)
		} else {
			b.releaseModel()
		}
		if err := <-unloadErr; !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("unload: got %v, want context.DeadlineExceeded", err)
		}
		if got := b.activeStreams.Load(); got != 1 {
			t.Errorf("active streams: got %d, want 1", got)
		}
	})
}
