package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const shutdownDeadline = 15 * time.Second

type application struct {
	stdout      io.Writer
	stderr      io.Writer
	clock       core.Clock
	env         config.Env
	resumeChain resumeChainFunc
}

type usageError struct {
	err   error
	usage string
}

type helpRequest struct{ usage string }

func (e *helpRequest) Error() string { return "help requested" }

func (e *usageError) Error() string { return e.err.Error() }
func (e *usageError) Unwrap() error { return e.err }

func main() {
	clock := core.SystemClock{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go superviseSignals(signals, done, cancel, clock, os.Stderr, os.Exit)

	app := application{stdout: os.Stdout, stderr: os.Stderr, clock: clock, env: config.OSEnv()}
	err := app.execute(ctx, os.Args[1:])
	close(done)
	signal.Stop(signals)
	if err == nil {
		return
	}
	var usage *usageError
	if errors.As(err, &usage) {
		_, _ = fmt.Fprintln(os.Stderr, "sentinel:", oneLine(usage.err))
		_, _ = fmt.Fprint(os.Stderr, usage.usage)
		os.Exit(2)
	}
	_, _ = fmt.Fprintln(os.Stderr, "sentinel:", oneLine(err))
	os.Exit(1)
}

func superviseSignals(
	signals <-chan os.Signal,
	done <-chan struct{},
	cancel context.CancelFunc,
	clock core.Clock,
	stderr io.Writer,
	exit func(int),
) {
	select {
	case <-done:
		return
	case <-signals:
		cancel()
	}
	timer := clock.NewTimer(shutdownDeadline)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-signals:
		_, _ = fmt.Fprintln(stderr, "sentinel: forced shutdown after second signal")
		exit(1)
	case <-timer.C():
		_, _ = fmt.Fprintf(stderr, "sentinel: forced shutdown after %s deadline\n", shutdownDeadline)
		exit(1)
	}
}

func (a application) execute(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return commandUsage(errors.New("a command is required"), globalUsage)
	}
	if args[0] == "-h" || args[0] == "--help" {
		_, err := fmt.Fprint(a.stdout, globalUsage)
		return err
	}
	var err error
	switch args[0] {
	case "version":
		err = a.runVersion(args[1:])
	case "migrate":
		err = a.runMigrate(ctx, args[1:])
	case "config":
		err = a.runConfig(args[1:])
	case "run":
		err = a.runService(ctx, args[1:])
	case "chain":
		err = a.runChain(ctx, args[1:])
	case "decode":
		err = a.runDecode(ctx, args[1:])
	case "live-check":
		err = a.runLiveCheck(ctx, args[1:])
	default:
		return commandUsage(fmt.Errorf("unknown command %q", args[0]), globalUsage)
	}
	var help *helpRequest
	if errors.As(err, &help) {
		_, writeErr := fmt.Fprint(a.stdout, help.usage)
		return writeErr
	}
	return err
}

func commandUsage(err error, usage string) error {
	return &usageError{err: err, usage: usage}
}

func oneLine(err error) string {
	return strings.Join(strings.Fields(err.Error()), " ")
}

const globalUsage = `Usage: sentinel <command> [options]

Commands:
  version
  migrate up|status
  config check
  run
  chain inspect --config FILE --chain NAME [--provider NAME]
  chain resume --config FILE --chain NAME [--provider NAME] [--rewind-to BLOCK]
  decode retry
  live-check
`
