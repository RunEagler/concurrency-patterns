package internal

import (
	"log"
	"os"
	"syscall"
)

// sendKill sends a SIGTERM to the current process
func sendKill() {
	p, _ := os.FindProcess(os.Getpid())
	if err := p.Signal(syscall.SIGTERM); err != nil {
		log.Fatalf("failed to signal: %v", err)
	}
}
