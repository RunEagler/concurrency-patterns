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

// Runner manages a single goroutine safely with proper lifecycle management,
// panic recovery, and cancellation support.
type Runner struct {
	mu       sync.Mutex
	ctx      context.Context
	cancel   context.CancelFunc
	wg       *sync.WaitGroup
	running  bool
	err      error
	panicVal interface{}
	doneCh   chan struct{}
}

// NewRunner creates a new Runner with the given context.
// If ctx is nil, context.Background() is used.
func NewRunner(ctx context.Context) *Runner {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	return &Runner{
		ctx:    ctx,
		cancel: cancel,
		wg:     &sync.WaitGroup{},
		doneCh: make(chan struct{}),
	}
}

// Start executes the given function in a goroutine.
// Returns ErrAlreadyRunning if a goroutine is already running.
// The function receives a context that will be cancelled when Stop is called.
func (r *Runner) Start(fn func(context.Context) error) error {
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return ErrAlreadyRunning
	}
	r.running = true
	r.err = nil
	r.panicVal = nil
	r.mu.Unlock()

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer func() {
			r.mu.Lock()
			r.running = false
			if rec := recover(); rec != nil {
				r.panicVal = rec
				r.err = fmt.Errorf("%w: %v\nstack trace:\n%s", ErrPanic, rec, debug.Stack())
			}
			r.mu.Unlock()
			r.Done()
		}()

		if err := fn(r.ctx); err != nil {
			r.mu.Lock()
			r.err = err
			r.mu.Unlock()
		}
	}()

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
func (r *Runner) Wait() {
	r.wg.Wait()
}

// StopAndWait stops the goroutine and waits for it to finish.
// Returns any error that occurred during execution.
func (r *Runner) StopAndWait() {
	r.Stop()
	r.Wait()
}

// IsRunning returns true if the goroutine is currently running.
func (r *Runner) IsRunning() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.running
}

// Err returns the error that occurred during execution, if any.
// Returns nil if no error occurred or if the goroutine is still running.
func (r *Runner) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// PanicValue returns the panic value if a panic occurred during execution.
// Returns nil if no panic occurred.
func (r *Runner) PanicValue() interface{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.panicVal
}

// Context returns the context associated with this runner.
func (r *Runner) Context() context.Context {
	return r.ctx
}

func (r *Runner) Shutdown(timeout time.Duration) error {
	r.Stop()

	done := make(chan error, 1)
	go func() {
		r.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("shutdown timeout after %v", timeout)
	}
}

func (r *Runner) Done() {
	close(r.doneCh)
}

func (r *Runner) SetWaitGroup(wg *sync.WaitGroup) {
	r.wg = wg
}

func (r *Runner) SetDoneCh(ch chan struct{}) {
	r.doneCh = ch
}
