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

// RunnerGroup is a non-thread-safe version that manages multiple goroutines
// with proper lifecycle management. Each goroutine is managed by its own Runner instance.
// This version does not use mutexes and is NOT safe for concurrent access.
// Use this only when you can guarantee single-threaded access or external synchronization.
type RunnerGroup struct {
	ctx         context.Context
	cancel      context.CancelFunc
	wg          *sync.WaitGroup
	runners     []*Runner
	size        int
	prepared    bool
	started     bool
	startSignal chan struct{}
	errors      []error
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
		wg:      &sync.WaitGroup{},
	}
}

// Prepare prepares all workers in the group with the given function.
// Each worker's goroutine is started but waits for Start() to be called before executing the function.
// The function receives the worker index and a context.
// Returns an error if the group is already prepared.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) Prepare(fn func(ctx context.Context, workerID int) error) error {
	if rg.prepared {
		return ErrAlreadyPrepared
	}

	rg.errors = make([]error, 0)
	rg.startSignal = make(chan struct{})

	// Create and start a runner for each worker (in waiting state)
	for i := 0; i < rg.size; i++ {
		runner := NewRunner(rg.ctx, rg.wg)
		rg.runners[i] = runner

		// Capture loop variable
		workerID := i + 1
		err := runner.Start(func(ctx context.Context) error {
			// Wait for start signal
			startSignal := rg.startSignal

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
			for j := 0; j < i; j++ {
				rg.runners[j].Stop()
			}
			rg.prepared = false
			return fmt.Errorf("failed to prepare worker %d: %w", i, err)
		}
	}

	rg.prepared = true

	return nil
}

// Start signals all prepared workers to begin execution simultaneously.
// Returns ErrNotPrepared if Prepare() hasn't been called yet.
// This method is idempotent - calling it multiple times has no effect after the first call.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) Start() error {
	if !rg.prepared {
		return ErrNotPrepared
	}

	if rg.started {
		return ErrAlreadyRunning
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
func (rg *RunnerGroup) Wait() {
	rg.wg.Wait()
}

// StopAndWait stops all workers and waits for them to finish.
func (rg *RunnerGroup) StopAndWait() {
	rg.Stop()
	rg.Wait()
}

// IsRunning returns true if the group is currently running.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) IsRunning() bool {
	return rg.started
}

// Errors returns all errors that occurred during execution.
// Each error is prefixed with the worker ID that generated it.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) Errors() []error {
	return rg.errors
}

// CollectErrors collects and returns all errors from completed workers.
// Should be called after Wait() completes.
// Each error is prefixed with the worker ID that generated it.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) CollectErrors() []error {
	var errs []error
	for i, runner := range rg.runners {
		if runner != nil && runner.Err() != nil {
			errs = append(errs, fmt.Errorf("worker %d: %w", i+1, runner.Err()))
		}
	}
	return errs
}

// Reset resets the group to allow reuse.
// Must be called after Wait() if you want to reuse the group.
// This clears all internal state including runners and errors.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) Reset() {
	// 新しいcontextを作成
	if rg.cancel != nil {
		rg.cancel()
	}
	rg.ctx, rg.cancel = context.WithCancel(rg.ctx)
	rg.started = false
	rg.prepared = false
	rg.runners = make([]*Runner, rg.size)
	rg.wg = &sync.WaitGroup{}
	rg.errors = make([]error, 0)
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
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) GetRunner(index int) *Runner {
	if index < 0 || index >= rg.size {
		return nil
	}

	return rg.runners[index]
}

// RunningCount returns the number of workers currently running.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) RunningCount() int {
	if !rg.IsRunning() {
		return 0
	}

	count := 0
	for _, runner := range rg.runners {
		if runner != nil && runner.IsRunning() {
			count++
		}
	}
	return count
}

// IsDone returns true if the group was started and all workers have finished.
// Returns false if the group was never started or is currently running.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) IsDone() bool {
	if !rg.prepared || !rg.started {
		return false
	}

	// Check if all runners have finished
	for _, runner := range rg.runners {
		if runner != nil && runner.IsRunning() {
			return false
		}
	}
	return true
}

// Shutdown shuts down workers sequentially in order (0 to size-1).
// Each worker is given the specified timeout to complete after being stopped.
// If a worker exceeds the timeout, an error is recorded and the next worker is shut down.
// All errors can be retrieved using the Errors() method.
// Call Reset() after Shutdown() if you want to reuse the group.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (rg *RunnerGroup) Shutdown(timeout time.Duration) {
	if !rg.IsRunning() {
		return
	}

	for i, runner := range rg.runners {
		if runner != nil {
			// Shutdown this runner with timeout
			if err := runner.Shutdown(timeout); err != nil {
				rg.errors = append(rg.errors, fmt.Errorf("worker %d: %w", i, err))
			}
		}
	}
}
