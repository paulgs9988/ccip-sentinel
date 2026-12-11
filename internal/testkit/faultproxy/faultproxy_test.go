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
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type dialResult struct {
	connection net.Conn
	err        error
}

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
	assertEOF(t, client)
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
	assertReset(t, client)
}

func TestRefuseNew(t *testing.T) {
	backend := newTCPBackend(t)
	proxy := New(t, backend.Addr())
	proxy.RefuseNew()
	assertRefused(t, proxy.Addr())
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
	if err := awaitParkedBounded(proxy, 6); err != nil {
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
				write(t, server, []byte("pass"))
				assertReadBounded(t, client, "pass")
				write(t, client, []byte("abc"))
			} else {
				write(t, client, []byte("pass"))
				assertReadBounded(t, server, "pass")
				write(t, server, []byte("abc"))
			}
			if err := awaitParkedBounded(proxy, 3); err != nil {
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
				assertReadBounded(t, server, "abc")
			} else {
				assertReadBounded(t, client, "abc")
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
	if err := awaitParkedBounded(proxy, 6); err != nil {
		t.Fatal(err)
	}
	proxy.Restore()
	assertReadBounded(t, server, "commit")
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
	assertRefused(t, proxy.Addr())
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
	pause := &registerPause{entered: make(chan struct{}), release: make(chan struct{})}
	proxy.mu.Lock()
	proxy.beforeRegister = pause
	proxy.mu.Unlock()
	results := make(chan dialResult, 1)
	go func() {
		connection, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", proxy.Addr())
		results <- dialResult{connection: connection, err: err}
	}()
	awaitChannel(t, pause.entered, "connection setup pause")
	proxy.RefuseNew()
	proxy.CutAll()
	close(pause.release)
	result := awaitDialResult(t, results)
	if result.err == nil {
		_, _ = result.connection.Write([]byte("probe"))
		if err := readFailsBounded(result.connection); err == nil {
			t.Fatal("connection survived RefuseNew followed by CutAll")
		} else if errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("connection survived RefuseNew followed by CutAll and remained open")
		}
		_ = result.connection.Close()
	} else if !errors.Is(result.err, syscall.ECONNRESET) {
		t.Fatalf("connect error = %v; want reset", result.err)
	}
	if err := proxy.AwaitActive(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
}

func awaitChannel(t testing.TB, signal <-chan struct{}, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatalf("%s did not arrive: %v", name, ctx.Err())
	}
}

func awaitDialResult(t testing.TB, result <-chan dialResult) dialResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case value := <-result:
		return value
	case <-ctx.Done():
		t.Fatalf("dial did not finish: %v", ctx.Err())
		return dialResult{err: ctx.Err()}
	}
}

func TestBackendDialFailureResetsAndCounts(t *testing.T) {
	proxy := New(t, "127.0.0.1:0")
	assertRefused(t, proxy.Addr())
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
	_, readErr := connection.Read(make([]byte, 1))
	if !errors.Is(readErr, syscall.ECONNRESET) {
		t.Fatalf("connection read error = %v; want connection reset", readErr)
	}
}

func assertEOF(t testing.TB, connection net.Conn) {
	t.Helper()
	if _, err := connection.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("connection read error = %v; want EOF", err)
	}
}

func assertRefused(t testing.TB, address string) {
	t.Helper()
	connection, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", address)
	if err != nil {
		if !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("connect error = %v; want connection reset", err)
		}
		return
	}
	t.Cleanup(func() { _ = connection.Close() })
	assertReset(t, connection)
}

func awaitParkedBounded(proxy *Proxy, n int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return proxy.AwaitParked(ctx, n)
}

func assertReadBounded(t testing.TB, connection net.Conn, want string) {
	t.Helper()
	type result struct {
		value []byte
		err   error
	}
	done := make(chan result, 1)
	go func() {
		value := make([]byte, len(want))
		_, err := io.ReadFull(connection, value)
		done <- result{value: value, err: err}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("read: %v", got.err)
		}
		if string(got.value) != want {
			t.Fatalf("read = %q, want %q", got.value, want)
		}
	case <-ctx.Done():
		_ = connection.Close()
		t.Fatalf("read %q did not complete: %v", want, ctx.Err())
	}
}

func readFailsBounded(connection net.Conn) error {
	done := make(chan error, 1)
	go func() { _, err := connection.Read(make([]byte, 1)); done <- err }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		_ = connection.Close()
		return ctx.Err()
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
