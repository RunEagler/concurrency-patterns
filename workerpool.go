package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"concurrency-patterns/internal"
)

// WorkerPool manages a pool of workers using runners
type WorkerPool[T any] struct {
	ctx       context.Context
	cancel    context.CancelFunc
	wg        *sync.WaitGroup
	workers   []*internal.Runner
	jobs      chan T
	processFn func(context.Context, T) error
	size      int
	started   bool
	mu        sync.Mutex

	OnError   func(error)
	OnSuccess func()
}

// NewWorkerPool creates a new worker pool with the specified number of workers
func NewWorkerPool[T any](ctx context.Context, size int, processFn func(context.Context, T) error) *WorkerPool[T] {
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

// Start starts all workers in the pool
func (wp *WorkerPool[T]) Start() error {
	wp.mu.Lock()
	defer wp.mu.Unlock()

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
			err := wp.processFn(ctx, job)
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

// Submit submits a job to the worker pool and returns the result
func (wp *WorkerPool[T]) Submit(input T) {

	select {
	case <-wp.ctx.Done():
		return
	case wp.jobs <- input:
		// Job submitted successfully, wait for result
	}

	return
}

// Stop stops all workers gracefully
func (wp *WorkerPool[T]) Stop() {
	wp.mu.Lock()
	defer wp.mu.Unlock()

	if !wp.started {
		return
	}

	// Close jobs channel to signal workers to finish current work
	close(wp.jobs)

	// Stop all runners
	for _, runner := range wp.workers {
		if runner != nil {
			runner.Stop()
		}
	}
}

// Wait waits for all workers to finish
func (wp *WorkerPool[T]) Wait() error {
	wp.wg.Wait()

	// Check if any worker encountered an error
	for i, runner := range wp.workers {
		if err := runner.Err(); err != nil {
			return fmt.Errorf("worker %d error: %w", i, err)
		}
	}

	return nil
}

// StopAndWait stops all workers and waits for them to finish
func (wp *WorkerPool[T]) StopAndWait() error {
	wp.Stop()
	return wp.Wait()
}

// Shutdown gracefully shuts down the worker pool with a timeout
func (wp *WorkerPool[T]) Shutdown(timeout time.Duration) error {
	wp.Stop()

	done := make(chan error, 1)
	go func() {
		done <- wp.Wait()
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case err := <-done:
		return err
	case <-timer.C:
		return fmt.Errorf("shutdown timeout after %v", timeout)
	}
}

// Size returns the number of workers in the pool
func (wp *WorkerPool[T]) Size() int {
	return wp.size
}
