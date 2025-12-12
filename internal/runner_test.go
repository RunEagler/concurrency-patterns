package internal

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRunner_Start_Success(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	executed := make(chan struct{})

	err := runner.Start(func(ctx context.Context) error {
		close(executed)
		return nil
	})
	assert.NoError(t, err, "expected no error")

	WaitWithTimeout100Millisecond(t, executed)
	runner.Wait()

	WaitWithTimeout100Millisecond(t, doneCh)
	assert.NoError(t, runner.Err(), "expected no error")
}

func TestRunner_Start_WithError(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	expectedErr := errors.New("test error")
	executed := make(chan struct{})

	err := runner.Start(func(ctx context.Context) error {
		close(executed)
		return expectedErr // Return an error
	})
	assert.NoError(t, err, "expected no error on start")

	WaitWithTimeout100Millisecond(t, executed)
	runner.Wait()

	WaitWithTimeout100Millisecond(t, doneCh)
	assert.Error(t, runner.Err(), "expected error, got nil")
	assert.ErrorIs(t, runner.Err(), expectedErr)
}

func TestRunner_Start_WithPanic(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	panicMsg := "test panic"
	executed := make(chan struct{})

	err := runner.Start(func(ctx context.Context) error {
		close(executed)
		panic(panicMsg) // Trigger a panic
	})

	assert.NoError(t, err, "expected no error on start")

	WaitWithTimeout100Millisecond(t, executed)
	runner.Wait()

	WaitWithTimeout100Millisecond(t, doneCh)
	assert.Error(t, runner.Err(), "expected error after panic")
	assert.ErrorIs(t, runner.Err(), ErrPanic)
	assert.Equal(t, panicMsg, runner.PanicValue())
}

func TestRunner_Start_AlreadyRunning(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	block := make(chan struct{})

	err := runner.Start(func(ctx context.Context) error {
		<-block
		return nil
	})

	assert.NoError(t, err, "expected no error on first start")

	// Try to start again while still running
	err = runner.Start(func(ctx context.Context) error {
		return nil
	})

	assert.ErrorIs(t, err, ErrAlreadyRunning)

	close(block)
	runner.Wait()

	WaitWithTimeout100Millisecond(t, doneCh)
	assert.NoError(t, runner.Err())
}

func TestRunner_Stop(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	cancelled := make(chan struct{})
	started := make(chan struct{})

	err := runner.Start(func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	})
	assert.NoError(t, err)

	WaitWithTimeout100Millisecond(t, started)
	runner.Stop()

	WaitWithTimeout100Millisecond(t, cancelled)
	runner.Wait()

	WaitWithTimeout100Millisecond(t, doneCh)
	assert.Error(t, runner.Err(), "expected context error")
}

func TestRunner_StopAndWait(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	started := make(chan struct{})
	finished := make(chan struct{})

	err := runner.Start(func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		close(finished)
		return ctx.Err()
	})

	assert.NoError(t, err)

	WaitWithTimeout100Millisecond(t, started)
	runner.StopAndWait()

	WaitWithTimeout100Millisecond(t, finished)
	WaitWithTimeout100Millisecond(t, doneCh)
	assert.Error(t, runner.Err(), "expected context error")
}

func TestRunner_IsRunning(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	assert.False(t, runner.IsRunning(), "runner should not be running initially")

	block := make(chan struct{})
	started := make(chan struct{})

	err := runner.Start(func(ctx context.Context) error {
		close(started)
		<-block
		return nil
	})
	assert.NoError(t, err)

	WaitWithTimeout100Millisecond(t, started)
	assert.True(t, runner.IsRunning(), "runner should be running")

	close(block)
	runner.Wait()

	WaitWithTimeout100Millisecond(t, doneCh)
	assert.False(t, runner.IsRunning(), "runner should not be running after completion")
}

func TestRunner_Context(t *testing.T) {
	doneCh := make(chan struct{})
	parentCtx := context.WithValue(context.Background(), "key", "value")
	runner := NewRunner(parentCtx)
	runner.SetDoneCh(doneCh)

	started := make(chan struct{})

	err := runner.Start(func(ctx context.Context) error {
		close(started)
		if ctx.Value("key") != "value" {
			return errors.New("context value not found")
		}
		return nil
	})

	assert.NoError(t, err)

	WaitWithTimeout100Millisecond(t, started)
	runner.Wait()

	WaitWithTimeout100Millisecond(t, doneCh)
	assert.NoError(t, runner.Err())
}

func TestRunner_Shutdown_Success(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	started := make(chan struct{})

	synctest.Test(t, func(t *testing.T) {
		err := runner.Start(func(ctx context.Context) error {
			close(started)

			for {
				select {
				case <-ctx.Done():
					return nil
				default:
					time.Sleep(100 * time.Millisecond)
				}
			}
		})

		assert.NoError(t, err)
		WaitWithTimeout100Millisecond(t, started)

		err = runner.Shutdown(1 * time.Second)
		assert.NoError(t, err, "expected no error on shutdown")

		WaitWithTimeout100Millisecond(t, doneCh)
		assert.NoError(t, runner.Err())
	})
}

func TestRunner_Shutdown_Timeout(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	started := make(chan struct{})
	block := make(chan struct{})

	synctest.Test(t, func(t *testing.T) {
		err := runner.Start(func(ctx context.Context) error {
			close(started)
			time.Sleep(10 * time.Second) // > shutdown timeout
			return nil
		})

		assert.NoError(t, err)
		WaitWithTimeout100Millisecond(t, started)

		err = runner.Shutdown(1 * time.Second)
		assert.Error(t, err, "expected timeout error")

		// Clean up
		close(block)
		runner.Wait()

		WaitWithTimeout100Millisecond(t, doneCh)
		assert.NoError(t, runner.Err())
	})

}

func TestRunner_ErrResetOnRestart(t *testing.T) {
	doneCh1 := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh1)

	// First run with error
	executed1 := make(chan struct{})
	err := runner.Start(func(ctx context.Context) error {
		close(executed1)
		return errors.New("first error")
	})

	assert.NoError(t, err, "expected no error on start")

	WaitWithTimeout100Millisecond(t, executed1)
	runner.Wait()

	WaitWithTimeout(t, doneCh1, 100*time.Millisecond)
	assert.Error(t, runner.Err(), "expected error after first run")

	// Second run without error
	doneCh2 := make(chan struct{})
	runner.SetDoneCh(doneCh2)

	executed2 := make(chan struct{})
	err = runner.Start(func(ctx context.Context) error {
		close(executed2)
		return nil
	})

	assert.NoError(t, err, "expected no error on restart")

	WaitWithTimeout100Millisecond(t, executed2)
	runner.Wait()

	WaitWithTimeout(t, doneCh2, 100*time.Millisecond)
	assert.NoError(t, runner.Err(), "expected no error after second run")
	assert.Nil(t, runner.PanicValue())
}

func TestRunner_PanicValueReset(t *testing.T) {
	doneCh1 := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh1)

	// First run with panic
	started1 := make(chan struct{})
	err := runner.Start(func(ctx context.Context) error {
		close(started1)
		panic("test panic")
	})

	assert.NoError(t, err, "expected no error on start")

	WaitWithTimeout100Millisecond(t, started1)
	runner.Wait()

	WaitWithTimeout(t, doneCh1, 100*time.Millisecond)
	assert.NotNil(t, runner.PanicValue(), "expected panic value after first run")

	// Second run without panic
	doneCh2 := make(chan struct{})
	runner.SetDoneCh(doneCh2)

	executed2 := make(chan struct{})
	err = runner.Start(func(ctx context.Context) error {
		close(executed2)
		return nil
	})

	assert.NoError(t, err, "expected no error on restart")

	WaitWithTimeout100Millisecond(t, executed2)
	runner.Wait()

	WaitWithTimeout(t, doneCh2, 100*time.Millisecond)
	assert.Nil(t, runner.PanicValue(), "expected nil panic value after second run")
}

func TestRunner_ContextCancellation(t *testing.T) {
	doneCh := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	runner := NewRunner(ctx)
	runner.SetDoneCh(doneCh)

	started := make(chan struct{})
	cancelled := make(chan struct{})

	err := runner.Start(func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	})

	assert.NoError(t, err)
	WaitWithTimeout100Millisecond(t, started)

	// Cancel parent context
	cancel()
	WaitWithTimeout100Millisecond(t, cancelled)

	runner.Wait()
	WaitWithTimeout100Millisecond(t, doneCh)
	assert.Error(t, runner.Err(), "expected context error")
}

func TestRunner_PanicErrorMessage(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	started := make(chan struct{})
	err := runner.Start(func(ctx context.Context) error {
		close(started)
		panic("custom panic message")
	})

	assert.NoError(t, err, "expected no error on start")

	<-started
	runner.Wait()

	WaitWithTimeout100Millisecond(t, doneCh)
	assert.Error(t, runner.Err(), "expected error after panic")

	errMsg := runner.Err().Error()
	assert.ErrorIs(t, runner.Err(), ErrPanic, "expected ErrPanic in error chain")

	// Check that error message contains panic value and stack trace
	assert.Contains(t, errMsg, "custom panic message")
	assert.Contains(t, errMsg, "stack trace:")
}

func TestRunner_WaitWithoutStart(t *testing.T) {
	doneCh := make(chan struct{})
	runner := NewRunner(nil)
	runner.SetDoneCh(doneCh)

	// Wait should return immediately if nothing was started
	done := make(chan struct{})
	go func() {
		runner.Wait()
		close(done)
	}()

	WaitWithTimeout100Millisecond(t, done)
}

func TestRunner_StopWithoutStart(t *testing.T) {
	runner := NewRunner(nil)

	// Stop should not panic when called without Start
	runner.Stop()

	WaitWithTimeout100Millisecond(t, runner.Context().Done())
}
