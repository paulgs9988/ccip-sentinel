// Package testkit provides deterministic infrastructure for tests.
package testkit

import (
	"container/heap"
	"context"
	"sync"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Clock is a manually advanced implementation of core.Clock.
type Clock struct {
	mu      sync.Mutex
	now     time.Time
	nextSeq uint64
	waiters waiterHeap
	changed chan struct{}
}

// NewClock returns a clock positioned at start.
func NewClock(start time.Time) *Clock {
	return &Clock{now: start, changed: make(chan struct{})}
}

var _ core.Clock = (*Clock)(nil)

// Now returns the clock's current time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock by one jump and fires every waiter now due.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.advanceLocked(c.now.Add(d))
	c.mu.Unlock()
}

// Set moves the clock to t and fires every waiter whose deadline was reached.
func (c *Clock) Set(t time.Time) {
	c.mu.Lock()
	c.advanceLocked(t)
	c.mu.Unlock()
}

// Run advances d one pending deadline at a time. waiters must be the number
// of loops which wait on this clock. A lower number can make Run reach the end
// before every loop has registered its next wait.
func (c *Clock) Run(ctx context.Context, d time.Duration, waiters int) error {
	if d <= 0 {
		return nil
	}
	end := c.Now().Add(d)
	for {
		c.mu.Lock()
		if !c.now.Before(end) {
			c.mu.Unlock()
			return ctx.Err()
		}
		c.mu.Unlock()
		if err := c.AwaitWaiters(ctx, waiters); err != nil {
			return err
		}

		c.mu.Lock()
		if err := ctx.Err(); err != nil {
			c.mu.Unlock()
			return err
		}
		if c.waiters.Len() < waiters {
			c.mu.Unlock()
			continue
		}
		if c.waiters.Len() == 0 {
			c.advanceLocked(end)
			c.mu.Unlock()
			return nil
		}
		target := c.waiters[0].deadline
		if target.After(end) {
			target = end
		}
		if target.Before(c.now) {
			target = c.now
		}
		c.advanceLocked(target)
		done := !c.now.Before(end)
		c.mu.Unlock()
		if done {
			return nil
		}
	}
}

// Sleep waits until d has elapsed on this clock or ctx ends.
func (c *Clock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	w := c.registerSleep(d)
	select {
	case <-w.ch:
		return nil
	case <-ctx.Done():
		if c.cancel(w) {
			return ctx.Err()
		}
		<-w.ch
		return nil
	}
}

// NewTimer returns a manually controlled timer.
func (c *Clock) NewTimer(d time.Duration) core.Timer {
	t := &fakeTimer{clock: c, ch: make(chan time.Time, 1)}
	c.mu.Lock()
	t.armLocked(d)
	c.mu.Unlock()
	return t
}

// AwaitWaiters waits until at least n sleeps or armed timers are pending.
func (c *Clock) AwaitWaiters(ctx context.Context, n int) error {
	for {
		c.mu.Lock()
		if c.waiters.Len() >= n {
			c.mu.Unlock()
			return nil
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *Clock) registerSleep(d time.Duration) *waiter {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.registerLocked(d, make(chan time.Time, 1), nil)
}

func (c *Clock) registerLocked(d time.Duration, ch chan time.Time, timer *fakeTimer) *waiter {
	w := &waiter{deadline: c.now.Add(d), seq: c.nextSeq, ch: ch, timer: timer, index: -1}
	c.nextSeq++
	heap.Push(&c.waiters, w)
	close(c.changed)
	c.changed = make(chan struct{})
	return w
}

func (c *Clock) cancel(w *waiter) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w.index < 0 {
		return false
	}
	heap.Remove(&c.waiters, w.index)
	return true
}

func (c *Clock) advanceLocked(t time.Time) {
	c.now = t
	for c.waiters.Len() > 0 && !c.waiters[0].deadline.After(c.now) {
		w := heap.Pop(&c.waiters).(*waiter)
		if w.timer != nil {
			w.timer.waiter = nil
			w.timer.pending = true
			deliver(w.timer.ch, w.deadline)
			continue
		}
		deliver(w.ch, w.deadline)
	}
}

func deliver(ch chan time.Time, value time.Time) {
	select {
	case ch <- value:
	default:
	}
}

type fakeTimer struct {
	clock   *Clock
	ch      chan time.Time
	waiter  *waiter
	pending bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	return t.stopLocked()
}

func (t *fakeTimer) Reset(d time.Duration) bool {
	t.clock.mu.Lock()
	wasActive := t.stopLocked()
	t.armLocked(d)
	t.clock.mu.Unlock()
	return wasActive
}

func (t *fakeTimer) armLocked(d time.Duration) {
	if d <= 0 {
		t.waiter = nil
		t.pending = true
		deliver(t.ch, t.clock.now.Add(d))
		return
	}
	t.waiter = t.clock.registerLocked(d, nil, t)
}

func (t *fakeTimer) stopLocked() bool {
	if t.waiter != nil && t.waiter.index >= 0 {
		heap.Remove(&t.clock.waiters, t.waiter.index)
		t.waiter = nil
		return true
	}
	if !t.pending {
		return false
	}
	t.pending = false
	select {
	case <-t.ch:
		return true
	default:
		return false
	}
}

type waiter struct {
	deadline time.Time
	seq      uint64
	ch       chan time.Time
	timer    *fakeTimer
	index    int
}

type waiterHeap []*waiter

func (h waiterHeap) Len() int { return len(h) }
func (h waiterHeap) Less(i, j int) bool {
	if h[i].deadline.Equal(h[j].deadline) {
		return h[i].seq < h[j].seq
	}
	return h[i].deadline.Before(h[j].deadline)
}
func (h waiterHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *waiterHeap) Push(x any) {
	w := x.(*waiter)
	w.index = len(*h)
	*h = append(*h, w)
}
func (h *waiterHeap) Pop() any {
	old := *h
	w := old[len(old)-1]
	old[len(old)-1] = nil
	w.index = -1
	*h = old[:len(old)-1]
	return w
}
