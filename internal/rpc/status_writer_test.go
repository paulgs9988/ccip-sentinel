package rpc

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

func TestStatusWriterRowsAndIdempotence(t *testing.T) {
	db := testkit.NewDB(t)
	seed := testkit.SeedChain(t, db, testkit.ChainSeed{ChainID: 1, Name: "writer-chain"})
	clock := testkit.NewClock(seed.UpdatedAt.Add(time.Hour))
	secret := "writer-secret-key"
	server := testServer(t, defaultScript(10, clock.Now()))
	pool, err := NewPool(1, PoolConfig{}, []ProviderConfig{{Name: "primary", URL: server.URL + "/" + secret + "?key=" + secret,
		HideHost: true}},
		nil, clock, seededJitter(1, 2), prometheus.NewRegistry(), "writer-chain")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.HeaderByTag(context.Background(), "latest"); err != nil {
		t.Fatal(err)
	}
	writer, err := NewStatusWriter(db, pool, clock, time.Minute, "indexer-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Write(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	if err := writer.Write(context.Background()); err != nil {
		t.Fatal(err)
	}
	var count int
	var name, host, state, circuit, reporter string
	var head uint64
	var updated time.Time
	err = db.QueryRow(context.Background(), `SELECT count(*) OVER (), name, host, state, circuit,
head_number, reporter, updated_at FROM provider_status WHERE chain_id = $1`, seed.ChainID).
		Scan(&count, &name, &host, &state, &circuit, &head, &reporter, &updated)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 || name != "primary" || state != "healthy" || circuit != "closed" || head != 10 ||
		reporter != "indexer-a" || !updated.Equal(clock.Now()) {
		t.Fatalf("row count=%d name=%s host=%s state=%s circuit=%s head=%d reporter=%s updated=%s",
			count, name, host, state, circuit, head, reporter, updated)
	}
	if host != "primary" || strings.Contains(host, secret) || strings.Contains(host, server.URL) {
		t.Fatalf("secret leaked to row host %q", host)
	}
}

type snapshotReporter struct {
	mu       sync.Mutex
	statuses []core.ProviderStatus
}

func (r *snapshotReporter) ProviderStatuses() []core.ProviderStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]core.ProviderStatus(nil), r.statuses...)
}

func (r *snapshotReporter) set(statuses ...core.ProviderStatus) {
	r.mu.Lock()
	r.statuses = append([]core.ProviderStatus(nil), statuses...)
	r.mu.Unlock()
}

func writerStatus(chain core.ChainID, name string) core.ProviderStatus {
	return core.ProviderStatus{ChainID: chain, Name: name, Host: name, State: core.ProviderHealthy,
		Circuit: core.CircuitClosed, Window: time.Minute}
}

func TestStatusWriterDeletesStaleProvidersInSnapshotTransaction(t *testing.T) {
	db := testkit.NewDB(t)
	seed := testkit.SeedChain(t, db, testkit.ChainSeed{ChainID: 1, Name: "writer-delete"})
	clock := testkit.NewClock(seed.UpdatedAt.Add(time.Hour))
	reporter := &snapshotReporter{}
	reporter.set(writerStatus(1, "keep"), writerStatus(1, "stale"))
	writer, err := NewStatusWriter(db, reporter, clock, time.Minute, "writer")
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Write(context.Background()); err != nil {
		t.Fatal(err)
	}
	reporter.set(writerStatus(1, "keep"))
	if err := writer.Write(context.Background()); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(context.Background(), `SELECT count(*) FROM provider_status WHERE chain_id = $1`, 1).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("rows=%d", count)
	}
}

func TestStatusWriterRunCountsFailureAndContinues(t *testing.T) {
	db := testkit.NewDB(t)
	seed := testkit.SeedChain(t, db, testkit.ChainSeed{ChainID: 1, Name: "writer-retry"})
	clock := testkit.NewClock(seed.UpdatedAt.Add(time.Hour))
	reporter := &snapshotReporter{}
	reporter.set(writerStatus(999, "bad-chain"))
	writer, err := NewStatusWriter(db, reporter, clock, time.Minute, "writer")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- writer.Run(ctx) }()
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if writer.FailedWrites() != 1 {
		t.Fatalf("failed writes=%d", writer.FailedWrites())
	}
	reporter.set(writerStatus(1, "recovered"))
	clock.Advance(time.Minute)
	if err := clock.AwaitWaiters(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error=%v", err)
	}
	var count int
	if err := db.QueryRow(context.Background(), `SELECT count(*) FROM provider_status WHERE chain_id = $1`, 1).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 || writer.FailedWrites() != 1 {
		t.Fatalf("rows=%d failed writes=%d", count, writer.FailedWrites())
	}
}
