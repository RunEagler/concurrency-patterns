package internal

import (
	"testing"
	"time"
)

// WaitWithTimeout100Millisecond waits for a channel to close with a 100ms timeout
func WaitWithTimeout100Millisecond[T any](t *testing.T, done <-chan T) {
	WaitWithTimeout(t, done, 100*time.Millisecond)
}

// WaitWithTimeout waits for a channel to close with a specified timeout
func WaitWithTimeout[T any](t *testing.T, done <-chan T, timeout time.Duration) {
	select {
	case <-done:
		// Success
	case <-time.After(timeout):
		t.Fatalf("timeout after %v waiting for done channel", timeout)
	}
}
