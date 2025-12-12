package internal

import (
	"log"
	"os"
	"syscall"
	"testing"
	"time"
)

func WaitWithTimeout100Millisecond[T any](t *testing.T, done <-chan T) {
	WaitWithTimeout(t, done, 100*time.Millisecond)
}

func WaitWithTimeout[T any](t *testing.T, done <-chan T, timeout time.Duration) {
	select {
	case <-done:
		// Success
	case <-time.After(timeout):
		t.Fatal("done timed out")
	}
}

// sendKill sends a SIGTERM to the current process
func sendKill() {
	p, _ := os.FindProcess(os.Getpid())
	if err := p.Signal(syscall.SIGTERM); err != nil {
		log.Fatalf("failed to signal: %v", err)
	}
}
