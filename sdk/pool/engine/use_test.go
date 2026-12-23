package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ardanlabs/kronk/sdk/pool/engine/loader"
)

func TestUseReacquiresHandleEvictedBeforeRequest(t *testing.T) {
	errUnloaded := errors.New("unloaded")
	pl := &preparedLoader{handles: make(map[string]*preparedHandle)}
	p, err := New(Config{
		Log:      func(context.Context, string, ...any) {},
		Resman:   newTestResourceManager(t),
		MaxItems: 1,
	}, pl)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.cache.StopAllGoroutines() })

	acquire := func(key string) (*preparedHandle, error) {
		return p.Acquire(t.Context(), loader.LoadRequest{ModelID: key, Key: key})
	}

	var calls int
	err = Use(errUnloaded, func() (*preparedHandle, error) { return acquire("a") }, func(h *preparedHandle) error {
		calls++
		if calls == 1 {
			// Another request loads b, which evicts a.
			if _, err := acquire("b"); err != nil {
				return err
			}
		}
		if h.unloadCalls.Load() > 0 {
			return fmt.Errorf("request: %w", errUnloaded)
		}
		return nil
	})
	if err != nil {
		t.Errorf("Use: got %v, want success on a reloaded handle", err)
	}
	if calls != 2 {
		t.Errorf("use calls: got %d, want 2", calls)
	}
}

func TestUseErrors(t *testing.T) {
	errUnloaded := errors.New("unloaded")
	errOther := errors.New("other")

	tests := []struct {
		name       string
		acquireErr error
		useErr     error
		want       error
		calls      int
	}{
		{name: "acquire fails", acquireErr: errOther, want: errOther},
		{name: "request fails", useErr: errOther, want: errOther, calls: 1},
		{name: "always unloaded", useErr: errUnloaded, want: ErrServerBusy, calls: maxUseAttempts},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls int
			err := Use(errUnloaded, func() (int, error) { return 0, tt.acquireErr }, func(int) error {
				calls++
				return tt.useErr
			})
			if !errors.Is(err, tt.want) {
				t.Errorf("Use: got %v, want %v", err, tt.want)
			}
			if calls != tt.calls {
				t.Errorf("use calls: got %d, want %d", calls, tt.calls)
			}
		})
	}
}
