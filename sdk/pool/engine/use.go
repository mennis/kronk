package engine

import (
	"errors"
	"fmt"
)

const maxUseAttempts = 3

// Use acquires a handle and passes it to use. A handle is not a lease: the
// pool can unload it before use starts a request. When that happens, use must
// return an error matching unloaded, and Use acquires the handle again. Use
// returns any other error as is, and ErrServerBusy if every attempt loses.
//
// Backends must return unloaded only for a request that had no effect.
func Use[H any](unloaded error, acquire func() (H, error), use func(H) error) error {
	var err error
	for range maxUseAttempts {
		h, acquireErr := acquire()
		if acquireErr != nil {
			return acquireErr
		}
		if err = use(h); !errors.Is(err, unloaded) {
			return err
		}
	}

	return fmt.Errorf("use: model unloaded %d times before the request started: %w: %w", maxUseAttempts, ErrServerBusy, err)
}
