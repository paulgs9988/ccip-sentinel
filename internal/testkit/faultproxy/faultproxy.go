// Package faultproxy provides a controllable TCP proxy for integration tests.
//
// RefuseNew accepts and resets connections instead of closing the listener, so
// Up can restore the same address. Depending on the TCP handshake race, a
// refused client sees that reset from connect or from its first read. Backend
// dial failures also reset the client and are counted. Held bytes are buffered
// by the proxy: Restore delivers them even when the sender has half-closed,
// unless CutAll discarded the connection.
// EOF is propagated with TCP half-close after any buffered bytes are delivered;
// the opposite direction remains usable until it also ends or the connection
// is cut. AwaitParked can observe at most one 32 KiB read in each direction per
// connection. CutAll alone can miss a connection still being established, as
// can Down followed immediately by Up; RefuseNew plus CutAll, or Down kept in
// effect until setup has finished, cannot.
package faultproxy

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
)

type ParkedBytes struct {
	ToBackend int
	ToClient  int
}

type CutOption func(*cutConfig)
type cutConfig struct{ reset bool }

// ResetConnections makes CutAll send TCP resets instead of graceful closes.
func ResetConnections() CutOption { return func(c *cutConfig) { c.reset = true } }

// ResetCut is an alias for ResetConnections.
func ResetCut() CutOption { return ResetConnections() }

// WithReset is an alias for ResetConnections.
func WithReset() CutOption { return ResetConnections() }

type Proxy struct {
	t        testing.TB
	backend  string
	listener net.Listener
	cancel   context.CancelFunc

	mu             sync.Mutex
	closed         bool
	refuse         bool
	holdToBackend  bool
	holdToClient   bool
	backendGate    chan struct{}
	clientGate     chan struct{}
	parked         ParkedBytes
	backendFailure int
	conns          map[*connection]struct{}
	changed        chan struct{}
	beforeRegister *registerPause
	wg             sync.WaitGroup
	once           sync.Once
}

type connection struct {
	client  net.Conn
	backend net.Conn
	done    chan struct{}
	once    sync.Once
}

type registerPause struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

type direction uint8

const (
	toBackend direction = iota + 1
	toClient
)

func New(t testing.TB, backend string) *Proxy {
	t.Helper()
	if parsed, err := url.Parse(backend); err == nil && parsed.Host != "" {
		backend = parsed.Host
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("faultproxy.New: listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &Proxy{t: t, backend: backend, listener: listener, cancel: cancel, conns: make(map[*connection]struct{}), changed: make(chan struct{}), backendGate: closedChannel(), clientGate: closedChannel()}
	p.wg.Add(1)
	go p.accept(ctx)
	t.Cleanup(p.close)
	return p
}

func (p *Proxy) Addr() string { return p.listener.Addr().String() }

func (p *Proxy) Active() int { p.mu.Lock(); defer p.mu.Unlock(); return len(p.conns) }

func (p *Proxy) AwaitActive(ctx context.Context, n int) error {
	for {
		p.mu.Lock()
		if len(p.conns) == n {
			p.mu.Unlock()
			return nil
		}
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (p *Proxy) Parked() ParkedBytes { p.mu.Lock(); defer p.mu.Unlock(); return p.parked }

// AwaitParked waits until at least n bytes are held. Each connection can park
// at most one 32 KiB read per direction at a time.
func (p *Proxy) AwaitParked(ctx context.Context, n int) error {
	for {
		p.mu.Lock()
		if p.parked.ToBackend+p.parked.ToClient >= n {
			p.mu.Unlock()
			return nil
		}
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (p *Proxy) BackendDialFailures() int { p.mu.Lock(); defer p.mu.Unlock(); return p.backendFailure }

// CutAll closes connections already registered with the proxy. A connection
// still being set up can escape; use RefuseNew before CutAll, or keep Down in
// effect, when setup races must also be covered.
func (p *Proxy) CutAll(opts ...CutOption) {
	config := cutConfig{}
	for _, opt := range opts {
		opt(&config)
	}
	p.mu.Lock()
	connections := p.connectionsLocked()
	p.mu.Unlock()
	for _, connection := range connections {
		connection.close(config.reset)
	}
}

func (p *Proxy) RefuseNew() { p.mu.Lock(); p.refuse = true; p.notifyLocked(); p.mu.Unlock() }

// Down atomically refuses new connections and cuts all established ones. Up
// must not immediately follow it when in-progress setup must also be excluded.
func (p *Proxy) Down(opts ...CutOption) {
	config := cutConfig{}
	for _, opt := range opts {
		opt(&config)
	}
	p.mu.Lock()
	p.refuse = true
	connections := p.connectionsLocked()
	p.notifyLocked()
	p.mu.Unlock()
	for _, connection := range connections {
		connection.close(config.reset)
	}
}

// Up ends refusal and all directional holds.
func (p *Proxy) Up() { p.Restore() }

func (p *Proxy) Hold()          { p.mu.Lock(); p.holdBackendLocked(); p.holdClientLocked(); p.mu.Unlock() }
func (p *Proxy) HoldToBackend() { p.mu.Lock(); p.holdBackendLocked(); p.mu.Unlock() }
func (p *Proxy) HoldToClient()  { p.mu.Lock(); p.holdClientLocked(); p.mu.Unlock() }

func (p *Proxy) holdBackendLocked() {
	if !p.holdToBackend {
		p.holdToBackend = true
		p.backendGate = make(chan struct{})
		p.notifyLocked()
	}
}
func (p *Proxy) holdClientLocked() {
	if !p.holdToClient {
		p.holdToClient = true
		p.clientGate = make(chan struct{})
		p.notifyLocked()
	}
}

func (p *Proxy) Restore() {
	p.mu.Lock()
	p.refuse = false
	if p.holdToBackend {
		p.holdToBackend = false
		close(p.backendGate)
	}
	if p.holdToClient {
		p.holdToClient = false
		close(p.clientGate)
	}
	p.notifyLocked()
	p.mu.Unlock()
}

func (p *Proxy) accept(ctx context.Context) {
	defer p.wg.Done()
	for {
		client, err := p.listener.Accept()
		if err != nil {
			p.mu.Lock()
			closed := p.closed
			p.mu.Unlock()
			if !closed {
				p.t.Errorf("faultproxy: accept: %v", err)
			}
			return
		}
		p.mu.Lock()
		refuse := p.refuse || p.closed
		p.mu.Unlock()
		if refuse {
			reset(client)
			continue
		}
		backend, err := (&net.Dialer{}).DialContext(ctx, "tcp", p.backend)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				reset(client)
				return
			}
			p.mu.Lock()
			p.backendFailure++
			p.notifyLocked()
			p.mu.Unlock()
			reset(client)
			continue
		}
		connection := &connection{client: client, backend: backend, done: make(chan struct{})}
		p.mu.Lock()
		pause := p.beforeRegister
		p.mu.Unlock()
		if pause != nil {
			pause.once.Do(func() { close(pause.entered) })
			select {
			case <-pause.release:
			case <-ctx.Done():
				_ = backend.Close()
				reset(client)
				return
			}
		}
		p.mu.Lock()
		if p.closed || p.refuse {
			p.mu.Unlock()
			_ = backend.Close()
			reset(client)
			continue
		}
		p.conns[connection] = struct{}{}
		p.notifyLocked()
		p.mu.Unlock()
		p.wg.Add(1)
		go p.forward(connection)
	}
}

func (p *Proxy) forward(connection *connection) {
	defer p.wg.Done()
	defer func() {
		connection.close(false)
		p.mu.Lock()
		delete(p.conns, connection)
		p.notifyLocked()
		p.mu.Unlock()
	}()
	results := make(chan bool, 2)
	go func() { results <- p.copy(connection, connection.backend, connection.client, toBackend) }()
	go func() { results <- p.copy(connection, connection.client, connection.backend, toClient) }()
	if cleanEOF := <-results; !cleanEOF {
		connection.close(false)
	}
	if cleanEOF := <-results; !cleanEOF {
		connection.close(false)
	}
}

func (p *Proxy) copy(connection *connection, dst, src net.Conn, direction direction) bool {
	buffer := make([]byte, 32*1024)
	for {
		n, readErr := src.Read(buffer)
		if n > 0 {
			if !p.forwardWhenRestored(connection, direction, n) {
				return false
			}
			if _, err := dst.Write(buffer[:n]); err != nil {
				return false
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				closeWrite(dst)
				return true
			}
			return false
		}
	}
}

func (p *Proxy) forwardWhenRestored(connection *connection, direction direction, n int) bool {
	p.mu.Lock()
	held, gate := p.directionStateLocked(direction)
	if held {
		p.addParkedLocked(direction, n)
		p.notifyLocked()
	}
	p.mu.Unlock()
	if !held {
		return true
	}
	select {
	case <-gate:
	case <-connection.done:
	}
	p.mu.Lock()
	p.addParkedLocked(direction, -n)
	p.notifyLocked()
	closed := channelClosed(connection.done)
	p.mu.Unlock()
	return !closed
}

func (p *Proxy) directionStateLocked(direction direction) (bool, chan struct{}) {
	if direction == toBackend {
		return p.holdToBackend, p.backendGate
	}
	return p.holdToClient, p.clientGate
}

func (p *Proxy) addParkedLocked(direction direction, n int) {
	if direction == toBackend {
		p.parked.ToBackend += n
	} else {
		p.parked.ToClient += n
	}
}

func (p *Proxy) close() {
	p.once.Do(func() {
		p.mu.Lock()
		p.closed, p.refuse = true, true
		if p.holdToBackend {
			p.holdToBackend = false
			close(p.backendGate)
		}
		if p.holdToClient {
			p.holdToClient = false
			close(p.clientGate)
		}
		connections := p.connectionsLocked()
		p.notifyLocked()
		p.mu.Unlock()
		p.cancel()
		_ = p.listener.Close()
		for _, connection := range connections {
			connection.close(false)
		}
		p.wg.Wait()
	})
}

func (p *Proxy) connectionsLocked() []*connection {
	result := make([]*connection, 0, len(p.conns))
	for connection := range p.conns {
		result = append(result, connection)
	}
	return result
}
func (p *Proxy) notifyLocked() { close(p.changed); p.changed = make(chan struct{}) }

func (c *connection) close(withReset bool) {
	c.once.Do(func() {
		close(c.done)
		if withReset {
			setLingerZero(c.client)
			setLingerZero(c.backend)
		}
		_ = c.client.Close()
		_ = c.backend.Close()
	})
}

func reset(connection net.Conn) { setLingerZero(connection); _ = connection.Close() }
func setLingerZero(connection net.Conn) {
	if tcp, ok := connection.(*net.TCPConn); ok {
		_ = tcp.SetLinger(0)
	}
}
func closeWrite(connection net.Conn) {
	if half, ok := connection.(interface{ CloseWrite() error }); ok {
		_ = half.CloseWrite()
	}
}
func channelClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
func closedChannel() chan struct{} { ch := make(chan struct{}); close(ch); return ch }
