package testkit

import (
	"container/heap"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestClockOrderingAndTies(t *testing.T) {
	start := time.Date(2025, 2, 3, 4, 5, 6, 0, time.UTC)
	clock := NewClock(start)
	clock.mu.Lock()
	first := clock.registerLocked(2*time.Second, make(chan time.Time, 1), nil)
	second := clock.registerLocked(time.Second, make(chan time.Time, 1), nil)
	third := clock.registerLocked(2*time.Second, make(chan time.Time, 1), nil)
	got := []*waiter{
		heap.Pop(&clock.waiters).(*waiter),
		heap.Pop(&clock.waiters).(*waiter),
		heap.Pop(&clock.waiters).(*waiter),
	}
	clock.mu.Unlock()
	if got[0] != second || got[1] != first || got[2] != third {
		t.Fatalf("waiter order = %p, %p, %p", got[0], got[1], got[2])
	}
}

func TestClockAdvanceDeliversDeadlineAndJumpTime(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := NewClock(start)
	done := make(chan time.Time, 1)
	go func() {
		if err := clock.Sleep(context.Background(), 3*time.Second); err != nil {
			done <- time.Time{}
			return
		}
		done <- clock.Now()
	}()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(10 * time.Second)
	if got := <-done; !got.Equal(start.Add(10 * time.Second)) {
		t.Fatalf("woken goroutine saw %s", got)
	}
}

func TestClockAwaitWaitersCountsOnlyPendingWaits(t *testing.T) {
	clock := NewClock(time.Time{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 2)
	go func() { done <- clock.Sleep(ctx, time.Second) }()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	timer := clock.NewTimer(2 * time.Second)
	if err := clock.AwaitWaiters(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	<-timer.C()
	canceled, stop := context.WithCancel(context.Background())
	stop()
	if err := clock.Sleep(canceled, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("already canceled Sleep = %v", err)
	}
	clock.mu.Lock()
	count := clock.waiters.Len()
	clock.mu.Unlock()
	if count != 0 {
		t.Fatalf("non-pending channels counted as waiters: %d", count)
	}
}

func TestClockCanceledSleepUnregisters(t *testing.T) {
	clock := NewClock(time.Time{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- clock.Sleep(ctx, time.Hour) }()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Sleep error = %v", err)
	}
	clock.mu.Lock()
	count := clock.waiters.Len()
	clock.mu.Unlock()
	if count != 0 {
		t.Fatalf("waiters after cancel = %d", count)
	}
}

func TestClockSleepCanceledBeforeRegistration(t *testing.T) {
	clock := NewClock(time.Time{})
	clock.mu.Lock()
	changed := clock.changed
	clock.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := clock.Sleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("Sleep error = %v", err)
	}
	clock.mu.Lock()
	count := clock.waiters.Len()
	clock.mu.Unlock()
	if count != 0 {
		t.Fatalf("pre-canceled Sleep registered %d waiters", count)
	}
	select {
	case <-changed:
		t.Fatal("pre-canceled Sleep briefly registered a waiter")
	default:
	}
}

func TestTimerMatchesSystemClock(t *testing.T) {
	type harness struct {
		name    string
		clock   core.Clock
		advance func(time.Duration)
	}
	fake := NewClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	harnesses := []harness{
		{name: "fake", clock: fake, advance: fake.Advance},
		{name: "system", clock: core.SystemClock{}, advance: func(d time.Duration) {
			barrier := core.SystemClock{}.NewTimer(d + 5*time.Millisecond)
			<-barrier.C()
		}},
	}
	scenarios := []struct {
		name string
		run  func(*testing.T, harness)
	}{
		{name: "new timer zero", run: func(t *testing.T, h harness) {
			receiveTimerValue(t, h.clock.NewTimer(0))
		}},
		{name: "new timer negative", run: func(t *testing.T, h harness) {
			receiveTimerValue(t, h.clock.NewTimer(-time.Second))
		}},
		{name: "stop armed", run: func(t *testing.T, h harness) {
			timer := h.clock.NewTimer(20 * time.Millisecond)
			if !timer.Stop() {
				t.Fatal("Stop returned false")
			}
			assertNoTimerValue(t, timer)
		}},
		{name: "stop elapsed unread", run: func(t *testing.T, h harness) {
			timer := h.clock.NewTimer(time.Millisecond)
			h.advance(2 * time.Millisecond)
			if !timer.Stop() {
				t.Fatal("Stop returned false")
			}
			assertNoTimerValue(t, timer)
		}},
		{name: "stop received", run: func(t *testing.T, h harness) {
			timer := h.clock.NewTimer(time.Millisecond)
			h.advance(2 * time.Millisecond)
			receiveTimerValue(t, timer)
			if timer.Stop() {
				t.Fatal("Stop returned true after receive")
			}
		}},
		{name: "reset armed", run: func(t *testing.T, h harness) {
			timer := h.clock.NewTimer(20 * time.Millisecond)
			if !timer.Reset(time.Millisecond) {
				t.Fatal("Reset returned false")
			}
			h.advance(2 * time.Millisecond)
			receiveTimerValue(t, timer)
		}},
		{name: "reset elapsed unread", run: func(t *testing.T, h harness) {
			timer := h.clock.NewTimer(time.Millisecond)
			h.advance(2 * time.Millisecond)
			if !timer.Reset(time.Millisecond) {
				t.Fatal("Reset returned false")
			}
			assertNoTimerValue(t, timer)
			h.advance(2 * time.Millisecond)
			receiveTimerValue(t, timer)
		}},
		{name: "reset received", run: func(t *testing.T, h harness) {
			timer := h.clock.NewTimer(time.Millisecond)
			h.advance(2 * time.Millisecond)
			receiveTimerValue(t, timer)
			if timer.Reset(time.Millisecond) {
				t.Fatal("Reset returned true after receive")
			}
			h.advance(2 * time.Millisecond)
			receiveTimerValue(t, timer)
		}},
	}
	for _, duration := range []struct {
		name  string
		value time.Duration
	}{{name: "zero", value: 0}, {name: "negative", value: -time.Second}} {
		scenarios = append(scenarios,
			struct {
				name string
				run  func(*testing.T, harness)
			}{name: "reset " + duration.name + " armed", run: func(t *testing.T, h harness) {
				timer := h.clock.NewTimer(time.Hour)
				if !timer.Reset(duration.value) {
					t.Fatal("Reset returned false")
				}
				receiveTimerValue(t, timer)
			}},
			struct {
				name string
				run  func(*testing.T, harness)
			}{name: "reset " + duration.name + " fired unread", run: func(t *testing.T, h harness) {
				timer := h.clock.NewTimer(0)
				if !timer.Reset(duration.value) {
					t.Fatal("Reset returned false")
				}
				receiveTimerValue(t, timer)
			}},
			struct {
				name string
				run  func(*testing.T, harness)
			}{name: "reset " + duration.name + " received", run: func(t *testing.T, h harness) {
				timer := h.clock.NewTimer(0)
				receiveTimerValue(t, timer)
				if timer.Reset(duration.value) {
					t.Fatal("Reset returned true")
				}
				receiveTimerValue(t, timer)
			}},
		)
	}
	for _, scenario := range scenarios {
		for _, h := range harnesses {
			t.Run(scenario.name+"/"+h.name, func(t *testing.T) { scenario.run(t, h) })
		}
	}
}

func receiveTimerValue(t *testing.T, timer core.Timer) {
	t.Helper()
	watchdog := core.SystemClock{}.NewTimer(500 * time.Millisecond)
	defer watchdog.Stop()
	select {
	case <-timer.C():
		return
	case <-watchdog.C():
		t.Fatal("timer did not deliver")
	}
}

func TestClockAdvanceNeverBlocksOnDelivery(t *testing.T) {
	clock := NewClock(time.Time{})
	timer := clock.NewTimer(time.Second).(*fakeTimer)
	timer.ch <- time.Time{}
	done := make(chan struct{})
	go func() {
		clock.Advance(time.Second)
		close(done)
	}()
	watchdog := core.SystemClock{}.NewTimer(500 * time.Millisecond)
	defer watchdog.Stop()
	select {
	case <-done:
	case <-watchdog.C():
		<-timer.ch
		<-done
		t.Fatal("Advance blocked on a full delivery channel")
	}
}

func assertNoTimerValue(t *testing.T, timer core.Timer) {
	t.Helper()
	select {
	case value := <-timer.C():
		t.Fatalf("unexpected timer value %s", value)
	default:
	}
}

func TestClockRunRepeatingSleep(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := NewClock(start)
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan time.Time, 6)
	go runSleepLoop(ctx, clock, time.Second, events)
	if err := clock.Run(context.Background(), 5*time.Second, 1); err != nil {
		t.Fatal(err)
	}
	for second := 1; second <= 5; second++ {
		if got := <-events; !got.Equal(start.Add(time.Duration(second) * time.Second)) {
			t.Fatalf("wake %d = %s", second, got)
		}
	}
	cancel()
}

func TestClockRunOrdersDifferentPeriods(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := NewClock(start)
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan string, 4)
	go runNamedSleepLoop(ctx, clock, 2*time.Second, "two", events)
	go runNamedSleepLoop(ctx, clock, 3*time.Second, "three", events)
	if err := clock.Run(context.Background(), 5*time.Second, 2); err != nil {
		t.Fatal(err)
	}
	want := []string{"two@2s", "three@3s", "two@4s"}
	for index, expected := range want {
		if got := <-events; got != expected {
			t.Fatalf("event %d = %q, want %q", index, got, expected)
		}
	}
	cancel()
}

func TestClockRunContextEndsWithTooFewWaiters(t *testing.T) {
	clock := NewClock(time.Time{})
	sleepCtx, stopSleep := context.WithCancel(context.Background())
	defer stopSleep()
	go func() { _ = clock.Sleep(sleepCtx, time.Second) }()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- clock.Run(runCtx, time.Second, 2) }()
	cancelRun()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v", err)
	}
}

func TestClockRunWithoutWaiters(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := NewClock(start)
	if err := clock.Run(context.Background(), 5*time.Second, 0); err != nil {
		t.Fatal(err)
	}
	if got := clock.Now(); !got.Equal(start.Add(5 * time.Second)) {
		t.Fatalf("Run time = %s", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := clock.Run(ctx, 0, 1); err != nil {
		t.Fatalf("Run with zero duration = %v", err)
	}
	if err := clock.Run(ctx, -time.Second, 1); err != nil {
		t.Fatalf("Run with negative duration = %v", err)
	}
}

func TestClockConcurrentSleepers(t *testing.T) {
	const count = 64
	clock := NewClock(time.Time{})
	start := make(chan struct{})
	errs := make(chan error, count)
	var goroutines sync.WaitGroup
	for i := range count {
		goroutines.Add(1)
		go func(delay time.Duration) {
			defer goroutines.Done()
			<-start
			errs <- clock.Sleep(context.Background(), delay)
		}(time.Duration(i%8+1) * time.Second)
	}
	close(start)
	if err := clock.AwaitWaiters(context.Background(), count); err != nil {
		t.Fatal(err)
	}

	var advancers sync.WaitGroup
	for range 8 {
		advancers.Add(1)
		go func() {
			defer advancers.Done()
			clock.Advance(time.Second)
		}()
	}
	advancers.Wait()
	goroutines.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func runSleepLoop(ctx context.Context, clock *Clock, period time.Duration, events chan<- time.Time) {
	for clock.Sleep(ctx, period) == nil {
		events <- clock.Now()
	}
}

func runNamedSleepLoop(ctx context.Context, clock *Clock, period time.Duration, name string, events chan<- string) {
	start := clock.Now()
	for clock.Sleep(ctx, period) == nil {
		events <- fmtDurationEvent(name, clock.Now().Sub(start))
	}
}

func fmtDurationEvent(name string, elapsed time.Duration) string {
	return name + "@" + elapsed.String()
}

func TestDueTimerDeliversCurrentTime(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := NewClock(start)
	expect := func(name string, timer core.Timer) {
		t.Helper()
		select {
		case got := <-timer.C():
			if !got.Equal(start) {
				t.Fatalf("%s delivered %s, want the current time %s", name, got, start)
			}
		default:
			t.Fatalf("%s did not fire at once", name)
		}
	}
	expect("a timer created with no duration", clock.NewTimer(0))
	expect("a timer created with a negative duration", clock.NewTimer(-time.Hour))
	timer := clock.NewTimer(time.Minute)
	timer.Reset(-time.Minute)
	expect("a timer reset to a negative duration", timer)
}
