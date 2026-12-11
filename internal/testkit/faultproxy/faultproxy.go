// Package faultproxy provides a controllable TCP proxy for integration tests.
// RefuseNew accepts a connection and immediately closes it with TCP linger set
// to zero, so clients observe a reset rather than connection-refused. Keeping
// the listener open is what lets Restore re-enable the same proxy address.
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

type Proxy struct {
	backend  string
	listener net.Listener
	cancel   context.CancelFunc

	mu       sync.Mutex
	closed   bool
	refuse   bool
	held     bool
	holdDone chan struct{}
	conns    map[*connection]struct{}
	wg       sync.WaitGroup
	once     sync.Once
}

type connection struct {
	client  net.Conn
	backend net.Conn
	once    sync.Once
}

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
	p := &Proxy{backend: backend, listener: listener, cancel: cancel, conns: make(map[*connection]struct{}), holdDone: closedChannel()}
	p.wg.Add(1)
	go p.accept(ctx, t)
	t.Cleanup(p.close)
	return p
}

func (p *Proxy) Addr() string { return p.listener.Addr().String() }

func (p *Proxy) Active() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

func (p *Proxy) CutAll() {
	p.mu.Lock()
	connections := make([]*connection, 0, len(p.conns))
	for connection := range p.conns {
		connections = append(connections, connection)
	}
	p.mu.Unlock()
	for _, connection := range connections {
		connection.close()
	}
}

func (p *Proxy) RefuseNew() {
	p.mu.Lock()
	p.refuse = true
	p.mu.Unlock()
}

func (p *Proxy) Hold() {
	p.mu.Lock()
	if !p.held {
		p.held = true
		p.holdDone = make(chan struct{})
	}
	p.mu.Unlock()
}

func (p *Proxy) Restore() {
	p.mu.Lock()
	p.refuse = false
	if p.held {
		p.held = false
		close(p.holdDone)
	}
	p.mu.Unlock()
}

func (p *Proxy) accept(ctx context.Context, t testing.TB) {
	defer p.wg.Done()
	for {
		client, err := p.listener.Accept()
		if err != nil {
			p.mu.Lock()
			closed := p.closed
			p.mu.Unlock()
			if !closed {
				t.Errorf("faultproxy: accept: %v", err)
			}
			return
		}
		p.mu.Lock()
		refuse := p.refuse
		p.mu.Unlock()
		if refuse {
			reset(client)
			continue
		}
		backend, err := (&net.Dialer{}).DialContext(ctx, "tcp", p.backend)
		if err != nil {
			_ = client.Close()
			if !errors.Is(err, context.Canceled) {
				t.Errorf("faultproxy: connect backend: %v", err)
			}
			continue
		}
		connection := &connection{client: client, backend: backend}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			connection.close()
			return
		}
		p.conns[connection] = struct{}{}
		p.mu.Unlock()
		p.wg.Add(1)
		go p.forward(connection)
	}
}

func (p *Proxy) forward(connection *connection) {
	defer p.wg.Done()
	defer func() {
		connection.close()
		p.mu.Lock()
		delete(p.conns, connection)
		p.mu.Unlock()
	}()
	done := make(chan struct{}, 2)
	go func() { p.copy(connection.backend, connection.client); done <- struct{}{} }()
	go func() { p.copy(connection.client, connection.backend); done <- struct{}{} }()
	<-done
	connection.close()
	<-done
}

func (p *Proxy) copy(dst, src net.Conn) {
	buffer := make([]byte, 32*1024)
	for {
		n, err := src.Read(buffer)
		if n > 0 {
			if !p.awaitRestore() {
				return
			}
			if _, writeErr := dst.Write(buffer[:n]); writeErr != nil {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return
			}
			return
		}
	}
}

func (p *Proxy) awaitRestore() bool {
	p.mu.Lock()
	closed := p.closed
	held := p.held
	done := p.holdDone
	p.mu.Unlock()
	if closed {
		return false
	}
	if held {
		<-done
		p.mu.Lock()
		closed = p.closed
		p.mu.Unlock()
	}
	return !closed
}

func (p *Proxy) close() {
	p.once.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.refuse = false
		if p.held {
			p.held = false
			close(p.holdDone)
		}
		connections := make([]*connection, 0, len(p.conns))
		for connection := range p.conns {
			connections = append(connections, connection)
		}
		p.mu.Unlock()
		p.cancel()
		_ = p.listener.Close()
		for _, connection := range connections {
			connection.close()
		}
		p.wg.Wait()
	})
}

func (c *connection) close() {
	c.once.Do(func() {
		_ = c.client.Close()
		_ = c.backend.Close()
	})
}

func reset(connection net.Conn) {
	if tcp, ok := connection.(*net.TCPConn); ok {
		_ = tcp.SetLinger(0)
	}
	_ = connection.Close()
}

func closedChannel() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}
