package internal

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"
)

var (
	ErrAlreadyRunning = errors.New("runner: already running")
	ErrPanic          = errors.New("runner: panic occurred")
)

// Runner is a non-thread-safe version that manages a single goroutine
// with proper lifecycle management, panic recovery, and cancellation support.
// This version does not use mutexes and is NOT safe for concurrent access.
// Use this only when you can guarantee single-threaded access or external synchronization.
type Runner struct {
	parentCtx context.Context
	ctx       context.Context
	cancel    context.CancelFunc
	wg        *sync.WaitGroup
	running   bool
	err       error
	panicVal  interface{}
	doneCh    chan struct{}
	goOnce    sync.Once

	OnDone func()
}

// NewRunner creates a new Runner with the given context.
// If ctx is nil, context.Background() is used.
func NewRunner(parentCtx context.Context, wg *sync.WaitGroup) *Runner {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if wg == nil {
		wg = &sync.WaitGroup{}
	}
	ctx, cancel := context.WithCancel(parentCtx)
	return &Runner{
		parentCtx: parentCtx,
		ctx:       ctx,
		cancel:    cancel,
		wg:        wg,
		doneCh:    make(chan struct{}),
	}
}

// Start executes the given function in a goroutine.
// Returns ErrAlreadyRunning if a goroutine is already running.
// The function receives a context that will be cancelled when Stop is called.
// To reuse the runner after a goroutine has finished, you must call Reset()
// before calling Start() again.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (r *Runner) Start(fn func(context.Context) error) error {
	if r.running {
		return ErrAlreadyRunning
	}
	r.running = true

	r.goOnce.Do(func() {
		r.wg.Go(func() {
			defer r.cancel()
			defer func() {
				if rec := recover(); rec != nil {
					r.panicVal = rec
					r.err = fmt.Errorf("%w: %v\nstack trace:\n%s", ErrPanic, rec, debug.Stack())
				}
				r.running = false
				r.signalDone()

				// Call OnDone callback if set
				if r.OnDone != nil {
					r.OnDone()
				}
			}()

			if err := fn(r.ctx); err != nil {
				r.setErr(err)
			}
		})
	})

	return nil
}

// Stop signals the goroutine to stop by cancelling the context.
// It does not wait for the goroutine to finish.
// Use Wait() or StopAndWait() to wait for completion.
func (r *Runner) Stop() {
	r.cancel()
}

// Wait blocks until the goroutine finishes execution.
// Returns any error that occurred during execution, including panics.
func (r *Runner) Wait() error {
	r.wg.Wait()
	return r.Err()
}

// WaitWithTimeout waits with timeout using the Done channel
func (r *Runner) WaitWithTimeout(timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-r.Done():
		return r.Err()
	case <-timer.C:
		return fmt.Errorf("wait timeout after %v", timeout)
	}
}

// StopAndWait stops the goroutine and waits for it to finish.
// Returns any error that occurred during execution.
func (r *Runner) StopAndWait() error {
	r.Stop()
	return r.Wait()
}

// IsRunning returns true if the goroutine is currently running.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (r *Runner) IsRunning() bool {
	return r.running
}

// Err returns the error that occurred during execution, if any.
// Returns nil if no error occurred or if the goroutine is still running.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (r *Runner) Err() error {
	return r.err
}

// PanicValue returns the panic value if a panic occurred during execution.
// Returns nil if no panic occurred.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (r *Runner) PanicValue() interface{} {
	return r.panicVal
}

// Context returns the context associated with this runner.
// If the runner is not currently running, it returns the parent context.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (r *Runner) Context() context.Context {
	return r.ctx
}

// Shutdown stops the runner and waits with timeout
func (r *Runner) Shutdown(timeout time.Duration) error {
	r.Stop()
	return r.WaitWithTimeout(timeout)
}

// Done returns a channel that is closed when the runner finishes
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (r *Runner) Done() <-chan struct{} {
	return r.doneCh
}

// SetOnDone sets the OnDone callback
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (r *Runner) SetOnDone(f func()) {
	r.OnDone = f
}

// Reset resets the runner's state for a new execution cycle.
func (r *Runner) Reset() error {
	if r.running {
		return ErrAlreadyRunning
	}
	r.err = nil
	r.panicVal = nil
	r.doneCh = make(chan struct{})
	r.ctx, r.cancel = context.WithCancel(r.parentCtx)
	r.goOnce = sync.Once{}

	return nil
}

// signalDone closes the done channel
func (r *Runner) signalDone() {
	close(r.doneCh)
}

func (r *Runner) setErr(err error) {
	r.err = err
}
