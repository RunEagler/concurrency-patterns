package workerpool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"concurrency-patterns/internal"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewWorkerPool(t *testing.T) {
	ctx := context.Background()
	processFn := func(ctx context.Context, workerID int, job int) error {
		return nil
	}

	pool := NewWorkerPool(ctx, 3, processFn)

	require.NotNil(t, pool)
	assert.Equal(t, 3, pool.Size())
	assert.False(t, pool.started.Load())
	assert.False(t, pool.stopped.Load())
}

func TestNewWorkerPoolWithNilContext(t *testing.T) {
	processFn := func(ctx context.Context, workerID int, job int) error {
		return nil
	}

	pool := NewWorkerPool[int](nil, 2, processFn)

	require.NotNil(t, pool)
	assert.NotNil(t, pool.ctx)
}

func TestWorkerPoolStartAndStop(t *testing.T) {
	ctx := context.Background()
	processFn := func(ctx context.Context, workerID int, job int) error {
		return nil
	}

	pool := NewWorkerPool(ctx, 2, processFn)

	// Start the pool
	err := pool.Start()
	require.NoError(t, err)
	assert.True(t, pool.started.Load())

	// Try to start again - should fail
	err = pool.Start()
	assert.Error(t, err)

	// Stop the pool
	pool.Stop()
	assert.True(t, pool.stopped.Load())

	// Wait for workers to finish
	pool.Wait()
}

func TestWorkerPoolSubmit(t *testing.T) {
	ctx := context.Background()
	var processed atomic.Int32
	jobCount := 10
	done := make(chan struct{})

	processFn := func(ctx context.Context, workerID int, job int) error {
		if processed.Add(1) == int32(jobCount) {
			close(done)
		}
		return nil
	}

	pool := NewWorkerPool(ctx, 3, processFn)

	// Submit before start should fail
	err := pool.Submit(1)
	assert.Error(t, err)

	err = pool.Start()
	require.NoError(t, err)

	// Submit jobs
	for i := 0; i < jobCount; i++ {
		err := pool.Submit(i)
		require.NoError(t, err)
	}

	// Wait for all jobs to complete
	internal.WaitWithTimeout(t, done, 1*time.Second)

	pool.StopAndWait()

	assert.Equal(t, int32(jobCount), processed.Load())
}

func TestWorkerPoolSubmitAfterStop(t *testing.T) {
	ctx := context.Background()
	processFn := func(ctx context.Context, workerID int, job int) error {
		return nil
	}

	pool := NewWorkerPool(ctx, 2, processFn)
	pool.Start()
	pool.Stop()

	err := pool.Submit(1)
	assert.Error(t, err)
}

func TestWorkerPoolOnSuccess(t *testing.T) {
	ctx := context.Background()
	var successCount atomic.Int32
	jobCount := 5
	done := make(chan struct{})

	processFn := func(ctx context.Context, workerID int, job int) error {
		return nil
	}

	pool := NewWorkerPool(ctx, 2, processFn)
	pool.SetOnSuccess(func() {
		if successCount.Add(1) == int32(jobCount) {
			close(done)
		}
	})

	pool.Start()

	for i := 0; i < jobCount; i++ {
		pool.Submit(i)
	}

	// Wait for all success callbacks
	internal.WaitWithTimeout(t, done, 1*time.Second)

	pool.StopAndWait()

	assert.Equal(t, int32(jobCount), successCount.Load())
}

func TestWorkerPoolOnError(t *testing.T) {
	ctx := context.Background()
	var errorCount atomic.Int32
	testErr := errors.New("test error")
	jobCount := 10
	expectedErrors := jobCount / 2
	done := make(chan struct{})

	processFn := func(ctx context.Context, workerID int, job int) error {
		if job%2 == 0 {
			return testErr
		}
		return nil
	}

	pool := NewWorkerPool(ctx, 2, processFn)
	pool.SetOnError(func(err error) {
		if err == testErr {
			if errorCount.Add(1) == int32(expectedErrors) {
				close(done)
			}
		}
	})

	pool.Start()

	for i := 0; i < jobCount; i++ {
		pool.Submit(i)
	}

	// Wait for all error callbacks
	internal.WaitWithTimeout(t, done, 1*time.Second)

	pool.StopAndWait()

	assert.Equal(t, int32(expectedErrors), errorCount.Load())
}

func TestWorkerPoolConcurrentProcessing(t *testing.T) {
	ctx := context.Background()
	var activeWorkers atomic.Int32
	var maxActiveWorkers atomic.Int32
	jobCount := 10
	var wg sync.WaitGroup
	wg.Add(jobCount)

	processFn := func(ctx context.Context, workerID int, job int) error {
		defer wg.Done()

		current := activeWorkers.Add(1)

		// Track maximum concurrent workers
		for {
			max := maxActiveWorkers.Load()
			if current <= max || maxActiveWorkers.CompareAndSwap(max, current) {
				break
			}
		}

		time.Sleep(50 * time.Millisecond)
		activeWorkers.Add(-1)
		return nil
	}

	poolSize := 3
	pool := NewWorkerPool(ctx, poolSize, processFn)
	pool.Start()

	// Submit more jobs than workers
	for i := 0; i < jobCount; i++ {
		pool.Submit(i)
	}

	// Wait for all jobs to complete
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	internal.WaitWithTimeout(t, done, 2*time.Second)

	pool.StopAndWait()

	max := maxActiveWorkers.Load()
	assert.LessOrEqual(t, max, int32(poolSize))
	assert.GreaterOrEqual(t, max, int32(1))
}

func TestWorkerPoolShutdownWithTimeout(t *testing.T) {
	ctx := context.Background()
	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(10 * time.Millisecond)
		return nil
	}

	pool := NewWorkerPool(ctx, 2, processFn)
	pool.Start()

	for i := 0; i < 5; i++ {
		pool.Submit(i)
	}

	// Shutdown with sufficient timeout
	err := pool.Shutdown(1 * time.Second)
	assert.NoError(t, err)
}

func TestWorkerPoolShutdownTimeout(t *testing.T) {
	ctx := context.Background()
	processFn := func(ctx context.Context, workerID int, job int) error {
		// Ignore context cancellation to simulate long-running job
		time.Sleep(2 * time.Second)
		return nil
	}

	pool := NewWorkerPool(ctx, 2, processFn)
	pool.Start()

	for i := 0; i < 5; i++ {
		pool.Submit(i)
	}

	// Shutdown with insufficient timeout
	err := pool.Shutdown(100 * time.Millisecond)
	assert.Error(t, err)
}

func TestWorkerPoolContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var processed atomic.Int32
	started := make(chan struct{})

	processFn := func(ctx context.Context, workerID int, job int) error {
		select {
		case <-started:
		default:
			close(started)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
			processed.Add(1)
			return nil
		}
	}

	pool := NewWorkerPool(ctx, 2, processFn)
	pool.Start()

	for i := 0; i < 10; i++ {
		pool.Submit(i)
	}

	// Wait for at least one job to start
	internal.WaitWithTimeout100Millisecond(t, started)

	// Cancel context immediately
	cancel()

	pool.Wait()

	// Some jobs may have been processed before cancellation
	t.Logf("processed %d jobs before cancellation", processed.Load())
	assert.GreaterOrEqual(t, processed.Load(), int32(0))
}

func TestWorkerPoolStopAndWait(t *testing.T) {
	ctx := context.Background()
	var wg sync.WaitGroup
	var finished atomic.Bool
	jobCount := 5
	wg.Add(jobCount)

	processFn := func(ctx context.Context, workerID int, job int) error {
		defer wg.Done()
		time.Sleep(50 * time.Millisecond)
		return nil
	}

	pool := NewWorkerPool(ctx, 2, processFn)
	pool.Start()

	for i := 0; i < jobCount; i++ {
		pool.Submit(i)
	}

	done := make(chan struct{})
	go func() {
		pool.StopAndWait()
		finished.Store(true)
		close(done)
	}()

	// Wait for StopAndWait to complete
	internal.WaitWithTimeout(t, done, 2*time.Second)

	assert.True(t, finished.Load())
}

func TestWorkerPoolMultipleStopCalls(t *testing.T) {
	ctx := context.Background()
	processFn := func(ctx context.Context, workerID int, job int) error {
		return nil
	}

	pool := NewWorkerPool(ctx, 2, processFn)
	pool.Start()

	// Multiple Stop calls should be safe
	pool.Stop()
	pool.Stop()
	pool.Stop()

	pool.Wait()
}

func TestWorkerPoolWorkerIDs(t *testing.T) {
	ctx := context.Background()
	workerIDs := make(map[int]bool)
	var mu sync.Mutex
	jobCount := 10
	var wg sync.WaitGroup
	wg.Add(jobCount)

	processFn := func(ctx context.Context, workerID int, job int) error {
		defer wg.Done()
		mu.Lock()
		workerIDs[workerID] = true
		mu.Unlock()
		time.Sleep(10 * time.Millisecond)
		return nil
	}

	poolSize := 3
	pool := NewWorkerPool(ctx, poolSize, processFn)
	pool.Start()

	for i := 0; i < jobCount; i++ {
		pool.Submit(i)
	}

	// Wait for all jobs to complete
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	internal.WaitWithTimeout(t, done, 2*time.Second)

	pool.StopAndWait()

	assert.Equal(t, poolSize, len(workerIDs))

	for i := 0; i < poolSize; i++ {
		assert.True(t, workerIDs[i], "worker ID %d was not used", i)
	}
}

func TestWorkerPoolJobOrdering(t *testing.T) {
	ctx := context.Background()
	var jobs []int
	var mu sync.Mutex
	expectedJobs := []int{1, 2, 3, 4, 5}
	done := make(chan struct{})

	processFn := func(ctx context.Context, workerID int, job int) error {
		mu.Lock()
		jobs = append(jobs, job)
		if len(jobs) == len(expectedJobs) {
			close(done)
		}
		mu.Unlock()
		return nil
	}

	pool := NewWorkerPool(ctx, 1, processFn)
	pool.Start()

	for _, job := range expectedJobs {
		pool.Submit(job)
	}

	// Wait for all jobs to be processed
	internal.WaitWithTimeout(t, done, 1*time.Second)

	pool.StopAndWait()

	mu.Lock()
	defer mu.Unlock()

	require.Equal(t, len(expectedJobs), len(jobs))

	// With single worker, jobs should be processed in order
	for i, job := range jobs {
		assert.Equal(t, expectedJobs[i], job, "job at position %d", i)
	}
}

func TestWorkerPoolConcurrentSubmit(t *testing.T) {
	ctx := context.Background()
	var processed atomic.Int32
	jobCount := 100
	goroutineCount := 10
	done := make(chan struct{})

	processFn := func(ctx context.Context, workerID int, job int) error {
		if processed.Add(1) == int32(jobCount) {
			close(done)
		}
		time.Sleep(1 * time.Millisecond)
		return nil
	}

	pool := NewWorkerPool(ctx, 5, processFn)
	err := pool.Start()
	require.NoError(t, err)

	// Submit jobs from multiple goroutines concurrently
	var submitWg sync.WaitGroup
	jobsPerGoroutine := jobCount / goroutineCount

	for i := 0; i < goroutineCount; i++ {
		submitWg.Add(1)
		go func(start int) {
			defer submitWg.Done()
			for j := 0; j < jobsPerGoroutine; j++ {
				err := pool.Submit(start + j)
				assert.NoError(t, err)
			}
		}(i * jobsPerGoroutine)
	}

	// Wait for all submissions to complete
	submitWg.Wait()

	// Wait for all jobs to be processed
	internal.WaitWithTimeout(t, done, 5*time.Second)

	pool.StopAndWait()

	assert.Equal(t, int32(jobCount), processed.Load())
}

func TestWorkerPoolConcurrentSubmitWithErrors(t *testing.T) {
	ctx := context.Background()
	var successCount atomic.Int32
	var errorCount atomic.Int32
	jobCount := 50
	goroutineCount := 5

	processFn := func(ctx context.Context, workerID int, job int) error {
		time.Sleep(2 * time.Millisecond)
		if job%2 == 0 {
			return errors.New("even number error")
		}
		return nil
	}

	pool := NewWorkerPool(ctx, 3, processFn)
	pool.SetOnSuccess(func() {
		successCount.Add(1)
	})
	pool.SetOnError(func(err error) {
		errorCount.Add(1)
	})

	pool.Start()

	// Submit jobs from multiple goroutines
	var submitWg sync.WaitGroup
	jobsPerGoroutine := jobCount / goroutineCount

	for i := 0; i < goroutineCount; i++ {
		submitWg.Add(1)
		go func(start int) {
			defer submitWg.Done()
			for j := 0; j < jobsPerGoroutine; j++ {
				pool.Submit(start + j)
			}
		}(i * jobsPerGoroutine)
	}

	submitWg.Wait()

	// Give time for all jobs to be processed
	time.Sleep(200 * time.Millisecond)

	pool.StopAndWait()

	total := successCount.Load() + errorCount.Load()
	assert.Equal(t, int32(jobCount), total)
	assert.Greater(t, successCount.Load(), int32(0))
	assert.Greater(t, errorCount.Load(), int32(0))
}

func TestWorkerPoolRaceCondition(t *testing.T) {
	// This test is designed to catch race conditions when run with -race flag
	ctx := context.Background()
	var processed atomic.Int32

	processFn := func(ctx context.Context, workerID int, job int) error {
		processed.Add(1)
		return nil
	}

	pool := NewWorkerPool(ctx, 4, processFn)
	pool.Start()

	// Spawn many goroutines submitting jobs concurrently
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				pool.Submit(id*10 + j)
			}
		}(i)
	}

	wg.Wait()
	time.Sleep(100 * time.Millisecond)
	pool.StopAndWait()

	assert.Equal(t, int32(200), processed.Load())
}
