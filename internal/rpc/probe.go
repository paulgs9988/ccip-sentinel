package rpc

import (
	"context"
	"errors"
	"sync"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Run probes idle and recovering providers until ctx ends. A Pool supports one
// concurrent Run invocation.
func (p *Pool) Run(ctx context.Context) error {
	if !p.running.CompareAndSwap(false, true) {
		return errors.New("rpc pool is already running")
	}
	p.activateGauges()
	defer func() {
		p.deactivateGauges()
		p.running.Store(false)
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.probeDue(ctx)
		if err := p.clock.Sleep(ctx, p.config.ProbeInterval); err != nil {
			return err
		}
	}
}

func (p *Pool) probeDue(ctx context.Context) {
	now := p.clock.Now()
	type probeTask struct {
		provider *provider
		halfOpen bool
	}
	tasks := make([]probeTask, 0, len(p.providers))
	for _, provider := range p.providers {
		if ctx.Err() != nil {
			return
		}
		provider.mu.Lock()
		due := provider.lastHeadAt.IsZero() || now.Sub(provider.lastHeadAt) >= p.config.ProbeInterval
		disabled := provider.disabled
		paused := now.Before(provider.pausedUntil)
		circuit := provider.circuit
		provider.mu.Unlock()
		if !due || disabled || paused {
			continue
		}
		halfOpen := false
		if circuit == core.CircuitOpen {
			halfOpen = provider.transitionHalfOpen(now)
			if !halfOpen {
				continue
			}
		} else if circuit != core.CircuitClosed {
			continue
		}
		tasks = append(tasks, probeTask{provider: provider, halfOpen: halfOpen})
	}
	var group sync.WaitGroup
	group.Add(len(tasks))
	for _, task := range tasks {
		go func() {
			defer group.Done()
			p.probeProvider(ctx, task.provider, task.halfOpen)
		}()
	}
	group.Wait()
}

func (p *Pool) probeProvider(ctx context.Context, provider *provider, halfOpen bool) {
	release, err := provider.acquireConcurrency(ctx, "eth_getBlockByNumber")
	if err != nil {
		if halfOpen {
			provider.finishHalfOpen(false)
		}
		return
	}
	defer release()
	if halfOpen {
		err = provider.verifyAgain(ctx)
	} else {
		err = provider.ensureVerified(ctx)
	}
	if err != nil {
		if halfOpen {
			provider.finishHalfOpen(false)
		}
		return
	}
	header, err := provider.endpoint.HeaderByTag(ctx, core.TagLatest)
	if err == nil {
		provider.recordHead(header)
	}
	if halfOpen {
		provider.finishHalfOpen(err == nil)
	}
}
