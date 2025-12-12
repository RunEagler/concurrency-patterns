package internal

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRunnerGroup_Prepare_Success(t *testing.T) {
	group := NewGroup(nil, 3)

	counter := atomic.Int32{}
	err := group.Prepare(func(ctx context.Context, workerID int) error {
		counter.Add(1)
		return nil
	})

	assert.NoError(t, err)
	assert.True(t, group.prepared)
	assert.Equal(t, 3, len(group.runners))
}

func TestRunnerGroup_Prepare_AlreadyPrepared(t *testing.T) {
	group := NewGroup(nil, 2)

	err := group.Prepare(func(ctx context.Context, workerID int) error {
		return nil
	})
	assert.NoError(t, err)

	// Try to prepare again
	err = group.Prepare(func(ctx context.Context, workerID int) error {
		return nil
	})
	assert.ErrorIs(t, err, ErrAlreadyPrepared)
}

func TestRunnerGroup_Start_Success(t *testing.T) {
	group := NewGroup(nil, 3)
	started := make(chan int, 3)

	synctest.Test(t, func(t *testing.T) {
		err := group.Prepare(func(ctx context.Context, workerID int) error {
			started <- workerID
			heavyProcess()
			return nil
		})
		assert.NoError(t, err)

		err = group.Start()
		assert.NoError(t, err)
		assert.True(t, group.started)

		synctest.Wait()

		// Wait for all workers to start
		for i := 0; i < 3; i++ {
			WaitWithTimeout(t, started, 10*time.Second)
		}

		group.Wait()
		assert.True(t, group.IsDone())
	})
}

func TestRunnerGroup_Start_NotPrepared(t *testing.T) {
	group := NewGroup(nil, 2)

	err := group.Start()
	assert.ErrorIs(t, err, ErrNotPrepared)
}

func TestRunnerGroup_Start_Idempotent(t *testing.T) {
	group := NewGroup(nil, 2)

	err := group.Prepare(func(ctx context.Context, workerID int) error {
		return nil
	})
	assert.NoError(t, err)

	err = group.Start()
	assert.NoError(t, err)

	// Call Start again - should be idempotent
	err = group.Start()
	assert.NoError(t, err)

	group.Wait()
}

func TestRunnerGroup_Stop(t *testing.T) {
	group := NewGroup(nil, 3)

	started := make(chan int, 3)
	cancelled := make(chan int, 3)
	err := group.Prepare(func(ctx context.Context, workerID int) error {
		started <- workerID
		<-ctx.Done()
		cancelled <- workerID
		return ctx.Err()
	})
	assert.NoError(t, err)

	err = group.Start()
	assert.NoError(t, err)

	// Wait for all workers to start
	for i := 0; i < 3; i++ {
		WaitWithTimeout100Millisecond(t, started)
	}

	group.Stop()

	// Wait for all workers to be cancelled
	for i := 0; i < 3; i++ {
		WaitWithTimeout100Millisecond(t, cancelled)
	}

	group.Wait()
}

func TestRunnerGroup_Wait(t *testing.T) {
	group := NewGroup(nil, 3)
	done := make(chan int, 3)

	synctest.Test(t, func(t *testing.T) {
		err := group.Prepare(func(ctx context.Context, workerID int) error {
			done <- workerID
			heavyProcess()
			return nil
		})
		assert.NoError(t, err)

		err = group.Start()
		assert.NoError(t, err)

		group.Wait()

		// All workers should have completed
		assert.Equal(t, 3, len(done))
		assert.False(t, group.started)
		assert.True(t, group.IsDone())
	})

}

func TestRunnerGroup_StopAndWait(t *testing.T) {
	group := NewGroup(nil, 3)

	started := make(chan int, 3)
	finished := make(chan int, 3)
	err := group.Prepare(func(ctx context.Context, workerID int) error {
		started <- workerID
		<-ctx.Done()
		finished <- workerID
		return nil
	})
	assert.NoError(t, err)

	err = group.Start()
	assert.NoError(t, err)

	// Wait for all workers to start
	for i := 0; i < 3; i++ {
		WaitWithTimeout100Millisecond(t, started)
	}

	group.StopAndWait()

	// All workers should have finished
	assert.Equal(t, 3, len(finished))
	assert.False(t, group.started)
}

func TestRunnerGroup_IsRunning(t *testing.T) {
	group := NewGroup(nil, 2)

	assert.False(t, group.IsRunning())

	started := make(chan int, 2)
	block := make(chan struct{})
	err := group.Prepare(func(ctx context.Context, workerID int) error {
		started <- workerID
		<-block
		return nil
	})
	assert.NoError(t, err)

	assert.False(t, group.IsRunning(), "not running before Start")

	err = group.Start()
	assert.NoError(t, err)

	// Wait for all workers to start
	for i := 0; i < 2; i++ {
		WaitWithTimeout100Millisecond(t, started)
	}

	assert.True(t, group.IsRunning(), "should be running after Start")

	close(block)
	group.Wait()

	assert.False(t, group.IsRunning(), "not running after Wait")
}

func TestRunnerGroup_GetRunner(t *testing.T) {
	group := NewGroup(nil, 3)

	err := group.Prepare(func(ctx context.Context, workerID int) error {
		return nil
	})
	assert.NoError(t, err)

	// Valid indices
	runner := group.GetRunner(0)
	assert.NotNil(t, runner)

	runner = group.GetRunner(2)
	assert.NotNil(t, runner)

	// Invalid indices
	runner = group.GetRunner(-1)
	assert.Nil(t, runner)

	runner = group.GetRunner(3)
	assert.Nil(t, runner)
}

func TestRunnerGroup_RunningCount(t *testing.T) {
	group := NewGroup(nil, 3)

	assert.Equal(t, 0, group.RunningCount())

	started := make(chan int, 3)
	block := make(chan struct{})
	err := group.Prepare(func(ctx context.Context, workerID int) error {
		started <- workerID
		<-block
		return nil
	})
	assert.NoError(t, err)

	err = group.Start()
	assert.NoError(t, err)

	// Wait for all workers to start
	for i := 0; i < 3; i++ {
		WaitWithTimeout100Millisecond(t, started)
	}

	count := group.RunningCount()
	assert.Equal(t, 3, count, "all workers should be running")

	close(block)
	group.Wait()

	assert.Equal(t, 0, group.RunningCount())
}

func TestRunnerGroup_WorkerWithError(t *testing.T) {
	group := NewGroup(nil, 3)

	testErr := errors.New("worker error")
	workerFunc := func(ctx context.Context, workerID int) error {
		if workerID == 2 {
			return testErr
		}
		return nil
	}

	err := group.Prepare(workerFunc)
	assert.NoError(t, err)

	err = group.Start()
	assert.NoError(t, err)

	group.Wait()

	// Check if the specific runner has the error
	runner := group.GetRunner(1) // workerID 2 is index 1
	assert.NotNil(t, runner)
	assert.Error(t, runner.Err())
}

func TestRunnerGroup_AllWorkersExecute(t *testing.T) {
	group := NewGroup(nil, 5)

	executedWorkers := make([]bool, 5)
	var mu sync.Mutex

	err := group.Prepare(func(ctx context.Context, workerID int) error {
		mu.Lock()
		executedWorkers[workerID-1] = true
		mu.Unlock()
		return nil
	})
	assert.NoError(t, err)

	err = group.Start()
	assert.NoError(t, err)

	group.Wait()

	mu.Lock()
	for i, executed := range executedWorkers {
		assert.True(t, executed, "worker %d should have executed", i+1)
	}
	mu.Unlock()
}

func TestRunnerGroup_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	group := NewGroup(ctx, 3)

	cancelled := make(chan int, 3)
	err := group.Prepare(func(ctx context.Context, workerID int) error {
		<-ctx.Done()
		cancelled <- workerID
		return ctx.Err()
	})
	assert.NoError(t, err)

	err = group.Start()
	assert.NoError(t, err)

	time.Sleep(10 * time.Millisecond)

	// Cancel parent context
	cancel()

	// All workers should be cancelled
	for i := 0; i < 3; i++ {
		select {
		case <-cancelled:
			// Worker cancelled
		case <-time.After(100 * time.Millisecond):
			t.Fatal("timeout waiting for worker to cancel")
		}
	}

	group.Wait()
}

func TestRunnerGroup_Errors(t *testing.T) {
	group := NewGroup(nil, 1)

	err := group.Prepare(func(ctx context.Context, workerID int) error {
		return nil
	})
	assert.NoError(t, err)

	// Initially no errors
	errs := group.Errors()
	assert.Empty(t, errs)

	err = group.Start()
	assert.NoError(t, err)

	group.Wait()

	// Still no errors after successful execution
	errs = group.Errors()
	assert.Empty(t, errs)
}

func TestRunnerGroup_Wait_WithoutStart(t *testing.T) {
	group := NewGroup(nil, 2)

	err := group.Prepare(func(ctx context.Context, workerID int) error {
		return nil
	})
	assert.NoError(t, err)

	// Wait should return immediately if not started
	done := make(chan struct{})
	go func() {
		group.Wait()
		close(done)
	}()

	WaitWithTimeout100Millisecond(t, done)
}

func TestRunnerGroup_PrepareFailure_Cleanup(t *testing.T) {
	group := NewGroup(nil, 3)

	callCount := atomic.Int32{}
	err := group.Prepare(func(ctx context.Context, workerID int) error {
		callCount.Add(1)
		// This should never be called during Prepare
		t.Fatal("worker function should not be called during Prepare")
		return nil
	})

	assert.NoError(t, err)
	assert.Equal(t, int32(0), callCount.Load(), "worker function should not be called before Start")
}

// heavyProcess simulates a time-consuming task.
func heavyProcess() {
	time.Sleep(1 * time.Second)
}
