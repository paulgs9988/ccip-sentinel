package core

import (
	"context"
	"time"
)

// Clock is the only source of time for code that waits, schedules or measures
// durations. Production code receives SystemClock; tests inject a fake and
// advance it explicitly, so no test has to sleep to observe time-dependent
// behaviour.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// Sleep blocks for d or until ctx ends, whichever comes first. It returns
	// ctx.Err() when the context ended first and nil otherwise.
	Sleep(ctx context.Context, d time.Duration) error
	// NewTimer returns a timer that fires once after d. A wait that may be
	// abandoned (one arm of a select) uses a timer and stops it when it is no
	// longer needed. There is deliberately no After: a channel that nobody
	// reads any more cannot be told apart from one somebody is waiting on,
	// and tests need to know exactly who is waiting on the clock.
	NewTimer(d time.Duration) Timer
}

// Timer is the subset of time.Timer that Clock implementations provide, with
// the semantics time.Timer has had since Go 1.23: once Stop or Reset has
// returned, no value from before that call is delivered on C.
type Timer interface {
	// C returns the channel on which the firing time is delivered.
	C() <-chan time.Time
	// Stop prevents the timer from firing. It returns true if the call
	// stopped the timer, which includes a timer whose time has come but whose
	// value has not been received, and false if the timer had already been
	// stopped or its value had been received.
	Stop() bool
	// Reset re-arms the timer to fire after d. It returns what Stop would
	// have returned.
	Reset(d time.Duration) bool
}

// SystemClock is the wall clock.
type SystemClock struct{}

var _ Clock = SystemClock{}

func (SystemClock) Now() time.Time { return time.Now() }

func (SystemClock) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (SystemClock) NewTimer(d time.Duration) Timer { return &systemTimer{t: time.NewTimer(d)} }

type systemTimer struct{ t *time.Timer }

func (s *systemTimer) C() <-chan time.Time        { return s.t.C }
func (s *systemTimer) Stop() bool                 { return s.t.Stop() }
func (s *systemTimer) Reset(d time.Duration) bool { return s.t.Reset(d) }
