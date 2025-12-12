package internal

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrGroupNotStarted = errors.New("runner group: not started")
	ErrAlreadyPrepared = errors.New("runner group: already prepared")
	ErrNotPrepared     = errors.New("runner group: not prepared")
)

// RunnerGroup manages multiple goroutines safely with proper lifecycle management.
// Each goroutine is managed by its own Runner instance.
type RunnerGroup struct {
	stateMu     sync.Mutex
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	runners     []*Runner
	size        int
	prepared    bool
	started     bool
	startSignal chan struct{}
	errors      []error
	errorsMu    sync.Mutex
}

// NewGroup creates a new RunnerGroup with the specified number of workers.
// If ctx is nil, context.Background() is used.
func NewGroup(ctx context.Context, size int) *RunnerGroup {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)

	return &RunnerGroup{
		ctx:     ctx,
		cancel:  cancel,
		size:    size,
		runners: make([]*Runner, size),
		errors:  make([]error, 0),
		wg:      sync.WaitGroup{},
	}
}

// Prepare prepares all workers in the group with the given function.
// Each worker's goroutine is started but waits for Start() to be called before executing the function.
// The function receives the worker index and a context.
// Returns an error if the group is already prepared.
func (rg *RunnerGroup) Prepare(fn func(ctx context.Context, workerID int) error) error {
	rg.stateMu.Lock()
	if rg.prepared {
		rg.stateMu.Unlock()
		return ErrAlreadyPrepared
	}
	rg.stateMu.Unlock()

	rg.errorsMu.Lock()
	rg.errors = make([]error, 0)
	rg.errorsMu.Unlock()

	rg.stateMu.Lock()
	rg.startSignal = make(chan struct{})
	rg.stateMu.Unlock()

	// Create and start a runner for each worker (in waiting state)
	for i := 0; i < rg.size; i++ {
		runner := NewRunner(rg.ctx)
		runner.SetWaitGroup(&rg.wg)

		rg.stateMu.Lock()
		rg.runners[i] = runner
		rg.stateMu.Unlock()

		// Capture loop variable
		workerID := i + 1
		err := runner.Start(func(ctx context.Context) error {
			// Wait for start signal
			rg.stateMu.Lock()
			startSignal := rg.startSignal
			rg.stateMu.Unlock()

			select {
			case <-startSignal:
				// Start processing
				return fn(ctx, workerID)
			case <-ctx.Done():
				return ctx.Err()
			}
		})

		if err != nil {
			// If we fail to start, stop all previously started runners
			rg.stateMu.Lock()
			for j := 0; j < i; j++ {
				rg.runners[j].Stop()
			}
			rg.prepared = false
			rg.stateMu.Unlock()
			return fmt.Errorf("failed to prepare worker %d: %w", i, err)
		}
	}

	rg.stateMu.Lock()
	rg.prepared = true
	rg.stateMu.Unlock()

	return nil
}

// Start signals all prepared workers to begin execution simultaneously.
// Returns ErrNotPrepared if Prepare() hasn't been called yet.
// This method is idempotent - calling it multiple times has no effect after the first call.
func (rg *RunnerGroup) Start() error {
	rg.stateMu.Lock()
	defer rg.stateMu.Unlock()

	if !rg.prepared {
		return ErrNotPrepared
	}

	if rg.started {
		return nil // Already started, idempotent
	}

	rg.started = true
	close(rg.startSignal)

	return nil
}

// Stop signals all workers to stop by cancelling the context.
// It does not wait for the workers to finish.
// Use Wait() or StopAndWait() to wait for completion.
func (rg *RunnerGroup) Stop() {
	rg.cancel()
}

// Wait blocks until all workers finish execution.
// Returns the first error encountered, or nil if all workers completed successfully.
// All errors can be retrieved using Errors() method.
// Can be called after Prepare() even if Start() hasn't been called (for shutdown before start).
func (rg *RunnerGroup) Wait() {
	rg.stateMu.Lock()
	started := rg.started
	rg.stateMu.Unlock()

	if !started {
		return
	}

	rg.wg.Wait()

	rg.stateMu.Lock()
	rg.started = false
	rg.prepared = false
	rg.stateMu.Unlock()
}

// StopAndWait stops all workers and waits for them to finish.
// Returns the first error encountered during execution.
func (rg *RunnerGroup) StopAndWait() {
	rg.Stop()
	rg.Wait()
}

// IsRunning returns true if the group is currently running.
func (rg *RunnerGroup) IsRunning() bool {
	rg.stateMu.Lock()
	defer rg.stateMu.Unlock()
	return rg.started
}

// Errors returns all errors that occurred during execution.
// Each error is prefixed with the worker ID that generated it.
func (rg *RunnerGroup) Errors() []error {
	rg.errorsMu.Lock()
	defer rg.errorsMu.Unlock()
	// Return a copy to avoid race conditions
	errs := make([]error, len(rg.errors))
	copy(errs, rg.errors)
	return errs
}

// Size returns the number of workers in the group.
func (rg *RunnerGroup) Size() int {
	return rg.size
}

// Context returns the context associated with this runner group.
func (rg *RunnerGroup) Context() context.Context {
	return rg.ctx
}

// GetRunner returns the runner at the specified index.
// Returns nil if the index is out of bounds or the group hasn't started.
func (rg *RunnerGroup) GetRunner(index int) *Runner {
	if index < 0 || index >= rg.size {
		return nil
	}

	rg.stateMu.Lock()
	defer rg.stateMu.Unlock()
	return rg.runners[index]
}

// RunningCount returns the number of workers currently running.
func (rg *RunnerGroup) RunningCount() int {
	rg.stateMu.Lock()
	started := rg.started
	runners := make([]*Runner, len(rg.runners))
	copy(runners, rg.runners)
	rg.stateMu.Unlock()

	if !started {
		return 0
	}

	count := 0
	for _, runner := range runners {
		if runner != nil && runner.IsRunning() {
			count++
		}
	}
	return count
}

func (rg *RunnerGroup) IsDone() bool {
	return rg.RunningCount() == 0
}

// Shutdown shuts down workers sequentially in order (0 to size-1).
// Each worker is given the specified timeout to complete after being stopped.
// If a worker exceeds the timeout, an error is recorded and the next worker is shut down.
// Returns the first error encountered, or nil if all workers shut down successfully.
// All errors can be retrieved using the Errors() method.
func (rg *RunnerGroup) Shutdown(timeout time.Duration) {
	rg.stateMu.Lock()
	started := rg.started
	runners := make([]*Runner, len(rg.runners))
	copy(runners, rg.runners)
	rg.stateMu.Unlock()

	if !started {
		return
	}

	for i, runner := range runners {
		if runner != nil {
			// Shutdown this runner with timeout
			if err := runner.Shutdown(timeout); err != nil {
				rg.errorsMu.Lock()
				rg.errors = append(rg.errors, fmt.Errorf("worker %d: %w", i, err))
				rg.errorsMu.Unlock()
			}
		}
	}

	rg.stateMu.Lock()
	rg.started = false
	rg.stateMu.Unlock()

	return
}
