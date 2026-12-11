package faultproxy

import (
	"context"
	"net"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestForwards(t *testing.T) {
	_, databaseURL := testkit.NewDBURL(t)
	proxy := New(t, databaseAddress(t, databaseURL))
	connection := connect(t, databaseURL, proxy.Addr())
	defer func() { _ = connection.Close(context.Background()) }()
	var got int
	if err := connection.QueryRow(context.Background(), "select 41 + 1").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != 42 || proxy.Active() != 1 {
		t.Fatalf("query = %d, active = %d", got, proxy.Active())
	}
}

func TestCutAllBreaksEstablishedConnection(t *testing.T) {
	_, databaseURL := testkit.NewDBURL(t)
	proxy := New(t, databaseAddress(t, databaseURL))
	connection := connect(t, databaseURL, proxy.Addr())
	proxy.CutAll()
	if _, err := connection.Exec(context.Background(), "select 1"); err == nil {
		t.Fatal("query on cut connection succeeded")
	}
	_ = connection.Close(context.Background())
	newConnection := connect(t, databaseURL, proxy.Addr())
	defer func() { _ = newConnection.Close(context.Background()) }()
	if _, err := newConnection.Exec(context.Background(), "select 1"); err != nil {
		t.Fatalf("new connection: %v", err)
	}
}

func TestRefuseNew(t *testing.T) {
	_, databaseURL := testkit.NewDBURL(t)
	proxy := New(t, databaseAddress(t, databaseURL))
	proxy.RefuseNew()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	config := proxyConfig(t, databaseURL, proxy.Addr())
	connection, err := pgx.ConnectConfig(ctx, config)
	if connection != nil {
		_ = connection.Close(context.Background())
	}
	if err == nil {
		t.Fatal("connection succeeded while RefuseNew was active")
	}
	if proxy.Active() != 0 {
		t.Fatalf("active = %d, want 0", proxy.Active())
	}
}

func TestHoldStallsWithoutClosing(t *testing.T) {
	_, databaseURL := testkit.NewDBURL(t)
	proxy := New(t, databaseAddress(t, databaseURL))
	connection := connect(t, databaseURL, proxy.Addr())
	proxy.Hold()
	before := proxy.Active()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	_, err := connection.Exec(ctx, "select 1")
	cancel()
	if err == nil || ctx.Err() == nil {
		t.Fatalf("held query error = %v, context = %v", err, ctx.Err())
	}
	if active := proxy.Active(); active != before {
		t.Fatalf("active changed while held: %d to %d", before, active)
	}
	proxy.Restore()
	_ = connection.Close(context.Background())
	newConnection := connect(t, databaseURL, proxy.Addr())
	defer func() { _ = newConnection.Close(context.Background()) }()
	if _, err := newConnection.Exec(context.Background(), "select 1"); err != nil {
		t.Fatalf("query after Restore: %v", err)
	}
}

func TestRestoreAfterEachMode(t *testing.T) {
	t.Run("cut", func(t *testing.T) {
		_, databaseURL := testkit.NewDBURL(t)
		proxy := New(t, databaseAddress(t, databaseURL))
		connection := connect(t, databaseURL, proxy.Addr())
		proxy.CutAll()
		_ = connection.Close(context.Background())
		proxy.Restore()
		assertNewQuery(t, databaseURL, proxy)
	})
	t.Run("refuse", func(t *testing.T) {
		_, databaseURL := testkit.NewDBURL(t)
		proxy := New(t, databaseAddress(t, databaseURL))
		proxy.RefuseNew()
		proxy.Restore()
		assertNewQuery(t, databaseURL, proxy)
	})
	t.Run("hold", func(t *testing.T) {
		_, databaseURL := testkit.NewDBURL(t)
		proxy := New(t, databaseAddress(t, databaseURL))
		proxy.Hold()
		proxy.Restore()
		assertNewQuery(t, databaseURL, proxy)
	})
}

func TestNoGoroutinesLeft(t *testing.T) {
	_, databaseURL := testkit.NewDBURL(t)
	proxy := New(t, databaseAddress(t, databaseURL))
	connection := connect(t, databaseURL, proxy.Addr())
	address := proxy.Addr()
	proxy.Hold()
	proxy.close()
	_ = connection.Close(context.Background())
	if proxy.Active() != 0 {
		t.Fatalf("active after close = %d", proxy.Active())
	}
	if connection, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", address); err == nil {
		_ = connection.Close()
		t.Fatal("proxy still accepts after close")
	}
}

func TestProxyStopsAtCleanup(t *testing.T) {
	_, databaseURL := testkit.NewDBURL(t)
	var address string
	t.Run("proxy", func(t *testing.T) {
		proxy := New(t, databaseAddress(t, databaseURL))
		address = proxy.Addr()
		connection := connect(t, databaseURL, address)
		_ = connection.Close(context.Background())
	})
	if connection, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", address); err == nil {
		_ = connection.Close()
		t.Fatal("proxy still accepts after cleanup")
	}
}

func assertNewQuery(t testing.TB, databaseURL string, proxy *Proxy) {
	t.Helper()
	connection := connect(t, databaseURL, proxy.Addr())
	defer func() { _ = connection.Close(context.Background()) }()
	if _, err := connection.Exec(context.Background(), "select 1"); err != nil {
		t.Fatal(err)
	}
}

func connect(t testing.TB, databaseURL, proxyAddress string) *pgx.Conn {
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
	config.Host = host
	config.Port = uint16(port)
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
