package rpc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/prometheus/client_golang/prometheus"
)

func TestStatusWriterRowsAndIdempotence(t *testing.T) {
	db := testkit.NewDB(t)
	seed := testkit.SeedChain(t, db, testkit.ChainSeed{ChainID: 1, Name: "writer-chain"})
	clock := testkit.NewClock(seed.UpdatedAt.Add(time.Hour))
	secret := "writer-secret-key"
	server := testServer(t, defaultScript(10, clock.Now()))
	pool, err := NewPool(1, PoolConfig{}, []ProviderConfig{{Name: "primary", URL: server.URL + "/" + secret + "?key=" + secret}},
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
	if strings.Contains(host, secret) {
		t.Fatalf("secret leaked to row host %q", host)
	}
}
