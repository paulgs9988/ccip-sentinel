package faultproxy

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"strconv"
	"sync"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestForwards(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	client := dial(t, proxy.Addr())
	server := backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	write(t, client, []byte("request"))
	assertRead(t, server, "request")
	write(t, server, []byte("response"))
	assertRead(t, client, "response")
}

func TestForwardsPostgreSQL(t *testing.T) {
	_, databaseURL := testkit.NewDBURL(t)
	proxy := New(t, databaseAddress(t, databaseURL))
	connection := connectPostgres(t, databaseURL, proxy.Addr())
	defer func() { _ = connection.Close(context.Background()) }()
	var got int
	if err := connection.QueryRow(context.Background(), "select 41 + 1").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != 42 {
		t.Fatalf("query = %d", got)
	}
}

func TestCutAllBreaksEstablishedConnection(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	client := dial(t, proxy.Addr())
	_ = backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	proxy.CutAll()
	if err := proxy.AwaitActive(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	one := []byte{0}
	if _, err := client.Read(one); err == nil {
		t.Fatal("cut connection remained readable")
	}
	client2 := dial(t, proxy.Addr())
	_ = backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	_ = client2.Close()
}

func TestCutAllCanReset(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	client := dial(t, proxy.Addr())
	_ = backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	proxy.CutAll(ResetConnections())
	buffer := []byte{0}
	if _, err := client.Read(buffer); err == nil {
		t.Fatal("reset cut remained readable")
	}
}

func TestRefuseNew(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	proxy.RefuseNew()
	client := dial(t, proxy.Addr())
	assertReset(t, client)
	if proxy.Active() != 0 {
		t.Fatalf("active = %d", proxy.Active())
	}
}

func TestHoldStallsWithoutClosing(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	client := dial(t, proxy.Addr())
	server := backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	proxy.Hold()
	write(t, client, []byte("abc"))
	write(t, server, []byte("xyz"))
	if err := proxy.AwaitParked(context.Background(), 6); err != nil {
		t.Fatal(err)
	}
	parked := proxy.Parked()
	if parked.ToBackend != 3 || parked.ToClient != 3 || proxy.Active() != 1 {
		t.Fatalf("parked/active = %+v/%d", parked, proxy.Active())
	}
	proxy.Restore()
	assertRead(t, server, "abc")
	assertRead(t, client, "xyz")
}

func TestDirectionalHolds(t *testing.T) {
	for _, test := range []struct {
		name      string
		hold      func(*Proxy)
		toBackend bool
	}{{"to-backend", (*Proxy).HoldToBackend, true}, {"to-client", (*Proxy).HoldToClient, false}} {
		t.Run(test.name, func(t *testing.T) {
			backend := newTCPBackend(t)
			proxy := New(t, backend.Addr())
			client := dial(t, proxy.Addr())
			server := backend.Next(t)
			if err := proxy.AwaitActive(context.Background(), 1); err != nil {
				t.Fatal(err)
			}
			test.hold(proxy)
			if test.toBackend {
				write(t, client, []byte("abc"))
			} else {
				write(t, server, []byte("abc"))
			}
			if err := proxy.AwaitParked(context.Background(), 3); err != nil {
				t.Fatal(err)
			}
			parked := proxy.Parked()
			if test.toBackend && (parked.ToBackend != 3 || parked.ToClient != 0) {
				t.Fatalf("parked = %+v", parked)
			}
			if !test.toBackend && (parked.ToClient != 3 || parked.ToBackend != 0) {
				t.Fatalf("parked = %+v", parked)
			}
			proxy.Restore()
			if test.toBackend {
				assertRead(t, server, "abc")
			} else {
				assertRead(t, client, "abc")
			}
		})
	}
}

func TestBytesParkedDuringHoldArriveAtRestoreAfterHalfClose(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	client := dialTCP(t, proxy.Addr())
	server := backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	proxy.HoldToBackend()
	write(t, client, []byte("commit"))
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := proxy.AwaitParked(context.Background(), 6); err != nil {
		t.Fatal(err)
	}
	proxy.Restore()
	assertRead(t, server, "commit")
	buffer := make([]byte, 1)
	if _, err := server.Read(buffer); !errors.Is(err, io.EOF) {
		t.Fatalf("half-close error = %v", err)
	}
}

func TestHalfCloseKeepsReplyDirectionOpen(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	client := dialTCP(t, proxy.Addr())
	server := backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	write(t, client, []byte("request"))
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	assertRead(t, server, "request")
	write(t, server, []byte("reply"))
	assertRead(t, client, "reply")
}

func TestCutReleasesParkedReader(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	client := dial(t, proxy.Addr())
	_ = backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	proxy.HoldToBackend()
	write(t, client, []byte("park"))
	if err := proxy.AwaitParked(context.Background(), 4); err != nil {
		t.Fatal(err)
	}
	proxy.CutAll()
	if err := proxy.AwaitActive(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if got := proxy.Parked(); got != (ParkedBytes{}) {
		t.Fatalf("parked after cut = %+v", got)
	}
}

func TestDownAndUp(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	client := dial(t, proxy.Addr())
	_ = backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	proxy.Down(ResetConnections())
	if err := proxy.AwaitActive(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	_ = client.Close()
	refused := dial(t, proxy.Addr())
	if _, err := refused.Read(make([]byte, 1)); err == nil {
		t.Fatal("Down accepted a usable connection")
	}
	proxy.Up()
	restored := dial(t, proxy.Addr())
	_ = backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	_ = restored.Close()
}

func TestRefuseAndCutCatchesConnectionsBeingSetUp(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	type dialResult struct {
		connection net.Conn
		err        error
	}
	const attempts = 32
	results := make(chan dialResult, attempts)
	for range attempts {
		go func() {
			connection, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", proxy.Addr())
			results <- dialResult{connection: connection, err: err}
		}()
	}
	proxy.RefuseNew()
	proxy.CutAll()
	for range attempts {
		result := <-results
		if result.err != nil {
			continue
		}
		_, _ = result.connection.Write([]byte("probe"))
		if _, err := result.connection.Read(make([]byte, 1)); err == nil {
			t.Fatal("connection survived RefuseNew followed by CutAll")
		}
		_ = result.connection.Close()
	}
	if err := proxy.AwaitActive(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
}

func TestBackendDialFailureResetsAndCounts(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	proxy := New(t, address)
	client := dial(t, proxy.Addr())
	assertReset(t, client)
	if proxy.BackendDialFailures() != 1 {
		t.Fatalf("failures = %d", proxy.BackendDialFailures())
	}
}

func TestRestoreAfterEachMode(t *testing.T) {
	for _, mode := range []struct {
		name  string
		apply func(*Proxy)
	}{{"refuse", (*Proxy).RefuseNew}, {"hold", (*Proxy).Hold}, {"down", func(p *Proxy) { p.Down() }}} {
		t.Run(mode.name, func(t *testing.T) {
			backend := newTCPBackend(t)
			proxy := New(t, backend.Addr())
			mode.apply(proxy)
			proxy.Restore()
			client := dial(t, proxy.Addr())
			_ = backend.Next(t)
			if err := proxy.AwaitActive(context.Background(), 1); err != nil {
				t.Fatal(err)
			}
			_ = client.Close()
		})
	}
}

func TestNoGoroutinesLeft(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	client := dial(t, proxy.Addr())
	_ = backend.Next(t)
	if err := proxy.AwaitActive(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	proxy.Hold()
	write(t, client, []byte("x"))
	if err := proxy.AwaitParked(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	proxy.close()
	if proxy.Active() != 0 {
		t.Fatalf("active = %d", proxy.Active())
	}
}

type tcpBackend struct {
	listener net.Listener
	accepted chan net.Conn
	mu       sync.Mutex
	conns    []net.Conn
	wg       sync.WaitGroup
	closed   chan struct{}
}

func newTCPBackend(t testing.TB) *tcpBackend {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &tcpBackend{listener: listener, accepted: make(chan net.Conn, 16), closed: make(chan struct{})}
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		for {
			connection, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			b.mu.Lock()
			b.conns = append(b.conns, connection)
			b.mu.Unlock()
			select {
			case b.accepted <- connection:
			case <-b.closed:
				_ = connection.Close()
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(b.closed)
		_ = listener.Close()
		b.mu.Lock()
		connections := append([]net.Conn(nil), b.conns...)
		b.mu.Unlock()
		for _, connection := range connections {
			_ = connection.Close()
		}
		b.wg.Wait()
	})
	return b
}

func (b *tcpBackend) Addr() string { return b.listener.Addr().String() }
func (b *tcpBackend) Next(t testing.TB) net.Conn {
	t.Helper()
	select {
	case connection := <-b.accepted:
		return connection
	case <-b.closed:
		t.Fatal("backend closed before accepting")
		return nil
	}
}

func dial(t testing.TB, address string) net.Conn {
	t.Helper()
	connection, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return connection
}
func dialTCP(t testing.TB, address string) *net.TCPConn {
	t.Helper()
	connection := dial(t, address)
	tcp, ok := connection.(*net.TCPConn)
	if !ok {
		t.Fatalf("connection type = %T", connection)
	}
	return tcp
}
func write(t testing.TB, connection net.Conn, value []byte) {
	t.Helper()
	if _, err := connection.Write(value); err != nil {
		t.Fatal(err)
	}
}
func assertRead(t testing.TB, connection net.Conn, want string) {
	t.Helper()
	got := make([]byte, len(want))
	if _, err := io.ReadFull(connection, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("read = %q, want %q", got, want)
	}
}

func assertReset(t testing.TB, connection net.Conn) {
	t.Helper()
	_, writeErr := connection.Write([]byte("probe"))
	_, readErr := connection.Read(make([]byte, 1))
	if !errors.Is(writeErr, syscall.ECONNRESET) && !errors.Is(readErr, syscall.ECONNRESET) {
		t.Fatalf("connection errors = write %v, read %v; want connection reset", writeErr, readErr)
	}
}

func connectPostgres(t testing.TB, databaseURL, proxyAddress string) *pgx.Conn {
	t.Helper()
	connection, err := pgx.ConnectConfig(context.Background(), proxyConfig(t, databaseURL, proxyAddress))
	if err != nil {
		t.Fatalf("connect through proxy: %v", err)
	}
	return connection
}
func proxyConfig(t testing.TB, databaseURL, proxyAddress string) *pgx.ConnConfig {
	t.Helper()
	config, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	host, portText, err := net.SplitHostPort(proxyAddress)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	config.Host, config.Port = host, uint16(port)
	return config
}
func databaseAddress(t testing.TB, databaseURL string) string {
	t.Helper()
	parsed, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	return parsed.Host
}
