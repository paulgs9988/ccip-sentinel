package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

func TestSignalContextHandlesInterruptAndTermination(t *testing.T) {
	for _, signal := range []string{"interrupt", "termination"} {
		t.Run(signal, func(t *testing.T) {
			// #nosec G204,G702 -- the current test binary and fixed test name form an isolated signal probe.
			command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSignalContextHelperProcess$")
			command.Env = append(os.Environ(), "SIMULATOR_TEST_SIGNAL="+signal)
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("signal helper: %v\n%s", err, output)
			}
		})
	}
}

func TestSignalContextHelperProcess(t *testing.T) {
	selected := os.Getenv("SIMULATOR_TEST_SIGNAL")
	if selected == "" {
		return
	}
	var sent os.Signal
	switch selected {
	case "interrupt":
		sent = os.Interrupt
	case "termination":
		sent = syscall.SIGTERM
	default:
		t.Fatalf("unknown signal %q", selected)
	}
	ctx, stop := signalContext(context.Background())
	defer stop()
	process, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Signal(sent); err != nil {
		t.Fatal(err)
	}
	bound, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	select {
	case <-ctx.Done():
		if err := ctx.Err(); err != context.Canceled {
			t.Fatalf("signal context error = %v", err)
		}
	case <-bound.Done():
		t.Fatal(fmt.Errorf("signal context did not stop: %w", bound.Err()))
	}
}
