package testkit

import (
	"context"
	"sync"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Pinner is a manually selected pinner and chain client.
type Pinner struct {
	mu          sync.Mutex
	upstreams   []*Upstream
	selected    int
	taken       int
	active      int
	activeBy    []int
	handed      []bool
	distrusted  []bool
	distrustLog []int
}

var (
	_ core.Pinner      = (*Pinner)(nil)
	_ core.ChainClient = (*Pinner)(nil)
)

// NewPinner returns a pinner over upstreams, initially selecting index zero.
func NewPinner(upstreams ...*Upstream) *Pinner {
	if len(upstreams) == 0 {
		panic("testkit.NewPinner: at least one upstream is required")
	}
	return &Pinner{
		upstreams: append([]*Upstream(nil), upstreams...), activeBy: make([]int, len(upstreams)),
		handed: make([]bool, len(upstreams)), distrusted: make([]bool, len(upstreams)),
	}
}

// Use selects the preferred upstream returned by subsequent Pin calls.
func (p *Pinner) Use(index int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if index < 0 || index >= len(p.upstreams) {
		panic("testkit.Pinner.Use: index out of range")
	}
	p.selected = index
}

// Pin returns the selected usable upstream, or the next usable upstream.
func (p *Pinner) Pin(ctx context.Context) (core.ChainClient, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, func() {}, p.canceled("Pin", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for offset := range len(p.upstreams) {
		index := (p.selected + offset) % len(p.upstreams)
		if !p.distrusted[index] {
			return p.pinLocked(index)
		}
	}
	return nil, func() {}, core.ErrNoProvider
}

// PinOther returns the first usable upstream not represented by avoid.
func (p *Pinner) PinOther(ctx context.Context, avoid ...core.ChainClient) (core.ChainClient, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, func() {}, p.canceled("PinOther", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	avoided := make([]bool, len(p.upstreams))
	for _, client := range avoid {
		index := p.indexLocked(client)
		if index < 0 || p.activeBy[index] == 0 {
			panic("testkit.Pinner.PinOther: avoid client was not obtained from this pinner or was released")
		}
		avoided[index] = true
	}
	for index := range p.upstreams {
		if !avoided[index] && !p.distrusted[index] {
			return p.pinLocked(index)
		}
	}
	return nil, func() {}, core.ErrNoProvider
}

func (p *Pinner) canceled(op string, err error) *core.Error {
	p.mu.Lock()
	chainID := p.upstreams[p.selected].chain.id
	p.mu.Unlock()
	return &core.Error{Kind: core.KindCanceled, Op: op, ChainID: chainID, Err: err}
}

// Distrust removes the provider behind client from future pin selection.
func (p *Pinner) Distrust(client core.ChainClient, reason error) {
	if reason == nil {
		panic("testkit.Pinner.Distrust: nil reason")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	index := p.indexLocked(client)
	if index < 0 || !p.handed[index] {
		panic("testkit.Pinner.Distrust: client was not obtained from this pinner")
	}
	p.distrusted[index] = true
	p.distrustLog = append(p.distrustLog, index)
}

// Distrusted returns provider indices passed to Distrust, in order.
func (p *Pinner) Distrusted() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int(nil), p.distrustLog...)
}

// PinsTaken reports the total number of successful pins.
func (p *Pinner) PinsTaken() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.taken
}

// PinsActive reports pins whose release function has not been called.
func (p *Pinner) PinsActive() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.active
}

func (p *Pinner) pinLocked(index int) (core.ChainClient, func(), error) {
	p.taken++
	p.active++
	p.activeBy[index]++
	p.handed[index] = true
	var once sync.Once
	release := func() {
		once.Do(func() {
			p.mu.Lock()
			p.active--
			p.activeBy[index]--
			p.mu.Unlock()
		})
	}
	return p.upstreams[index], release, nil
}

func (p *Pinner) indexLocked(client core.ChainClient) int {
	for index, upstream := range p.upstreams {
		if client == upstream {
			return index
		}
	}
	return -1
}

func (p *Pinner) current() *Upstream {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.upstreams[p.selected]
}

func (p *Pinner) ChainID() core.ChainID { return p.current().ChainID() }

func (p *Pinner) HeaderByNumber(ctx context.Context, number uint64) (core.Header, error) {
	return p.current().HeaderByNumber(ctx, number)
}

func (p *Pinner) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	return p.current().HeaderByTag(ctx, tag)
}

func (p *Pinner) HeadersByNumbers(ctx context.Context, numbers []uint64) ([]core.Header, error) {
	return p.current().HeadersByNumbers(ctx, numbers)
}

func (p *Pinner) Logs(ctx context.Context, filter core.LogFilter, from, to uint64) ([]core.Log, core.Header, error) {
	return p.current().Logs(ctx, filter, from, to)
}

func (p *Pinner) TransactionByHash(ctx context.Context, hash core.Hash) (core.Transaction, error) {
	return p.current().TransactionByHash(ctx, hash)
}

func (p *Pinner) Call(ctx context.Context, to core.Address, data []byte, at core.BlockRef) ([]byte, error) {
	return p.current().Call(ctx, to, data, at)
}
