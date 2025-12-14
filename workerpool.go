package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"concurrency-patterns/internal"
)

// WorkerPool manages a pool of workers using runners.
// This is NOT thread-safe and should only be accessed from a single goroutine.
// Worker goroutines run internally but the public methods (Start, Stop, Submit, etc.)
// must be called from a single controlling goroutine.
type WorkerPool[T any] struct {
	ctx       context.Context
	cancel    context.CancelFunc
	wg        *sync.WaitGroup
	workers   []*internal.Runner
	jobs      chan T
	processFn func(ctx context.Context, workerID int, job T) error
	size      int
	started   bool
	stopped   bool

	OnError   func(error)
	OnSuccess func()
}

const (
	defaultSubmitTimeout = 5 * time.Second
)

// NewWorkerPool creates a new worker pool with the specified number of workers
func NewWorkerPool[T any](ctx context.Context, size int, processFn func(ctx context.Context, workerID int, job T) error) *WorkerPool[T] {
	if ctx == nil {
		ctx = context.Background()
	}

	poolCtx, cancel := context.WithCancel(ctx)
	wg := &sync.WaitGroup{}

	return &WorkerPool[T]{
		ctx:       poolCtx,
		cancel:    cancel,
		wg:        wg,
		workers:   make([]*internal.Runner, size),
		jobs:      make(chan T, size*2), // buffered channel
		processFn: processFn,
		size:      size,
	}
}

func (wp *WorkerPool[T]) SetOnError(f func(error)) {
	wp.OnError = f
}

func (wp *WorkerPool[T]) SetOnSuccess(f func()) {
	wp.OnSuccess = f
}

// Start starts all workers in the pool.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (wp *WorkerPool[T]) Start() error {
	if wp.started {
		return fmt.Errorf("worker pool already started")
	}

	for i := 0; i < wp.size; i++ {
		runner := internal.NewRunner(wp.ctx, wp.wg)
		wp.workers[i] = runner

		workerID := i
		err := runner.Start(func(ctx context.Context) error {
			return wp.workerLoop(ctx, workerID)
		})

		if err != nil {
			return fmt.Errorf("failed to start worker %d: %w", i, err)
		}
	}

	wp.started = true
	return nil
}

// workerLoop is the main loop for each worker
func (wp *WorkerPool[T]) workerLoop(ctx context.Context, workerID int) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case job, ok := <-wp.jobs:
			if !ok {
				// jobs channel closed, worker should exit
				return nil
			}

			// Process the job
			err := wp.processFn(ctx, workerID, job)
			if err != nil {
				if wp.OnError != nil {
					wp.OnError(err)
				}
			} else {
				if wp.OnSuccess != nil {
					wp.OnSuccess()
				}
			}
		}
	}
}

// Submit submits a job to the worker pool.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (wp *WorkerPool[T]) Submit(input T) error {
	if !wp.started {
		return fmt.Errorf("worker pool not started")
	}

	if wp.stopped {
		return fmt.Errorf("worker pool is stopped")
	}

	timer := time.NewTimer(defaultSubmitTimeout)
	defer timer.Stop()
	select {
	case <-wp.ctx.Done():
		return wp.ctx.Err()
	case wp.jobs <- input:
		// Job submitted successfully
	case <-timer.C:
		return fmt.Errorf("submit timeout")
	}

	return nil
}

// Stop stops all workers gracefully.
// WARNING: This method is NOT thread-safe. Do not call concurrently.
func (wp *WorkerPool[T]) Stop() {
	if !wp.started || wp.stopped {
		return
	}

	// Set stopped flag before closing the channel to prevent new submissions
	wp.stopped = true

	// Cancel the pool context to signal all workers to stop
	wp.cancel()

	// Close jobs channel to signal workers to finish current work
	close(wp.jobs)

	// Stop all runners (they should already be stopping due to context cancellation)
	for _, runner := range wp.workers {
		if runner != nil {
			runner.Stop()
		}
	}
}

// Wait waits for all workers to finish
func (wp *WorkerPool[T]) Wait() {
	wp.wg.Wait()
}

// StopAndWait stops all workers and waits for them to finish
func (wp *WorkerPool[T]) StopAndWait() {
	wp.Stop()
	wp.Wait()
}

// Shutdown gracefully shuts down the worker pool with a timeout
func (wp *WorkerPool[T]) Shutdown(timeout time.Duration) error {
	wp.Stop()

	done := make(chan struct{})
	go func() {
		wp.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
		return nil
	case <-timer.C:
		return fmt.Errorf("shutdown timeout after %v", timeout)
	}
}

// Size returns the number of workers in the pool
func (wp *WorkerPool[T]) Size() int {
	return wp.size
}
