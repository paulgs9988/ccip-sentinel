package lifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type enrichmentLeaseManager struct{ checkErr error }

func (m enrichmentLeaseManager) Acquire(context.Context, string, string, time.Duration) (core.Lease, error) {
	return core.Lease{}, errors.New("not implemented")
}
func (m enrichmentLeaseManager) Renew(context.Context, core.Lease, time.Duration) (core.Lease, error) {
	return core.Lease{}, errors.New("not implemented")
}
func (m enrichmentLeaseManager) Release(context.Context, core.Lease) error { return nil }
func (m enrichmentLeaseManager) CheckFence(context.Context, pgx.Tx, core.Lease) error {
	return m.checkErr
}
func (m enrichmentLeaseManager) Revoke(context.Context, pgx.Tx, string, time.Time) error {
	return nil
}

var _ core.LeaseManager = enrichmentLeaseManager{}

type staticPinner struct{ client core.ChainClient }

func (p staticPinner) Pin(context.Context) (core.ChainClient, func(), error) {
	return p.client, func() {}, nil
}
func (p staticPinner) PinOther(context.Context, ...core.ChainClient) (core.ChainClient, func(), error) {
	return nil, nil, core.ErrNoProvider
}
func (staticPinner) Distrust(core.ChainClient, error) {}

func TestEnrichExecutionCallKindsAndSummaryIsolation(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 701, Selector: 9701, Name: "enrich-dest"})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("enrichment call kinds"))
	offRamp := testAddress(41)
	other := testAddress(42)
	from := testAddress(43)
	verifierA, verifierB := testAddress(51), testAddress(52)
	cases := []struct {
		name  string
		to    core.Address
		input []byte
	}{
		{"don16", offRamp, selectorInput(ccip.SelectorExecute16DON)},
		{"manual16", offRamp, selectorInput(ccip.SelectorManualExecute16)},
		{"direct20", offRamp, execute20Input([]core.Address{verifierA, verifierB}, 0)},
		{"direct20_override", offRamp, execute20Input([]core.Address{verifierA}, 500_000)},
		{"through_contract20", other, execute20Input([]core.Address{verifierB}, 1)},
		{"other_selector20", offRamp, selectorInput(0x11223344)},
	}
	specs := make([]testkit.LogSpec, len(cases))
	for i := range cases {
		item := &cases[i]
		specs[i] = testkit.LogSpec{Address: offRamp, Tx: item.name, From: from, To: &item.to, Input: item.input}
	}
	header, logs := chain.MineBlock(specs...)
	for i := range cases {
		version := core.Version20
		if i < 2 {
			version = core.Version16
		}
		insertExecutionRow(t, pool, seed.ChainID, header, logs[i], offRamp, version, i)
	}
	projector, registry := enrichmentProjector(t, pool, seed)
	lease := core.Lease{Name: "ingest/701", Holder: "holder", Token: 1}
	worked, err := projector.EnrichOnce(t.Context(), seed.ChainID, staticPinner{chain.Client()}, enrichmentLeaseManager{}, lease)
	if err != nil || worked != len(cases) {
		t.Fatalf("EnrichOnce = (%d, %v), want (%d, nil)", worked, err, len(cases))
	}

	type gotRow struct {
		name        string
		manual      *bool
		verifiers   [][]byte
		override    *bool
		errorReason *string
	}
	rows, err := pool.Query(t.Context(), `
SELECT convert_from(return_data, 'UTF8'), manual, verifiers, gas_limit_override, enrich_error
FROM message_executions ORDER BY log_index`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []gotRow
	for rows.Next() {
		var row gotRow
		if err := rows.Scan(&row.name, &row.manual, &row.verifiers, &row.override, &row.errorReason); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if got[0].manual == nil || *got[0].manual || got[1].manual == nil || !*got[1].manual {
		t.Fatalf("1.6 manual results = %v, %v", got[0].manual, got[1].manual)
	}
	if len(got[2].verifiers) != 2 || got[2].override == nil || *got[2].override {
		t.Fatalf("direct 2.0 result = verifiers %x override %v", got[2].verifiers, got[2].override)
	}
	if len(got[3].verifiers) != 1 || got[3].override == nil || !*got[3].override {
		t.Fatalf("direct 2.0 override result = verifiers %x override %v", got[3].verifiers, got[3].override)
	}
	if got[4].verifiers != nil || got[4].override != nil || got[4].errorReason != nil {
		t.Fatalf("through-contract details = %x, %v, %v; want unknown without guessed error", got[4].verifiers, got[4].override, got[4].errorReason)
	}
	if got[5].errorReason == nil || !strings.Contains(*got[5].errorReason, "unknown 2.0 execution selector") {
		t.Fatalf("other selector reason = %v", got[5].errorReason)
	}

	worked, err = projector.EnrichOnce(t.Context(), seed.ChainID, staticPinner{chain.Client()}, enrichmentLeaseManager{}, lease)
	if err != nil || worked != 0 {
		t.Fatalf("second EnrichOnce = (%d, %v), want no work", worked, err)
	}
	if got := counterByLabel(t, registry, "sentinel_lifecycle_enrichment_total", "outcome"); got["ok"] != float64(len(cases)) {
		t.Fatalf("enrichment outcomes = %v", got)
	}
}

func TestEnrichMalformedDirectCallRecordsReason(t *testing.T) {
	pool, seed, chain, projector := oneExecutionEnrichment(t, "malformed", selectorInput(ccip.SelectorExecute20))
	if _, err := pool.Exec(t.Context(), `UPDATE message_executions SET version='2.0'`); err != nil {
		t.Fatal(err)
	}
	if _, err := projector.EnrichOnce(t.Context(), seed.ChainID, staticPinner{chain.Client()}, enrichmentLeaseManager{}, core.Lease{}); err != nil {
		t.Fatal(err)
	}
	var state string
	var reason *string
	if err := pool.QueryRow(t.Context(), `SELECT enrichment, enrich_error FROM message_executions`).Scan(&state, &reason); err != nil {
		t.Fatal(err)
	}
	if state != "done" || reason == nil || !strings.Contains(*reason, "execute call") {
		t.Fatalf("malformed call = (%q, %v), want done with decode reason", state, reason)
	}
}

func TestEnrichDoesNotRewriteSummary(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 708, Selector: 9708, Name: "summary-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 709, Selector: 9709, Name: "summary-dest"})
	history := mustHistory(t, 708, source, dest, core.Version20, false, true)
	projector := newTestProjector(t, pool, []testkit.ChainSeed{source, dest}, Config{})
	base := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(time.Minute),
		Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{history.Executions[0].Log}, Source: core.SourceLive}})
	var before time.Time
	if err := pool.QueryRow(t.Context(), `SELECT updated_at FROM messages WHERE message_id=$1`, history.Send.Event.(ccip.Send).MessageID.Bytes()).Scan(&before); err != nil {
		t.Fatal(err)
	}
	to := history.Executions[0].Log.Address
	tx := core.Transaction{ChainID: dest.ChainID, Hash: history.Executions[0].Log.TxHash,
		BlockNumber: history.Executions[0].Log.BlockNumber, BlockHash: history.Executions[0].Log.BlockHash,
		From: testAddress(91), To: &to, Input: execute20Input(nil, 0)}
	client := &fixedTransactionClient{ChainClient: testkit.NewChain(t, dest.ChainID).Client(), tx: tx}
	if _, err := projector.EnrichOnce(t.Context(), dest.ChainID, staticPinner{client}, enrichmentLeaseManager{}, core.Lease{}); err != nil {
		t.Fatal(err)
	}
	var after time.Time
	if err := pool.QueryRow(t.Context(), `SELECT updated_at FROM messages WHERE message_id=$1`, history.Send.Event.(ccip.Send).MessageID.Bytes()).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if !after.Equal(before) {
		t.Fatalf("message updated_at changed from %s to %s", before, after)
	}
}

func TestEnrichReorgBetweenFetchAndWrite(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 710, Selector: 9710, Name: "enrich-reorg"})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("enrichment reorg"))
	offRamp, from := testAddress(101), testAddress(102)
	oldSpec := testkit.LogSpec{Address: offRamp, Tx: "old", From: from, To: &offRamp, Input: selectorInput(ccip.SelectorExecute16DON)}
	oldHeader, oldLogs := chain.MineBlock(oldSpec)
	insertExecutionRow(t, pool, seed.ChainID, oldHeader, oldLogs[0], offRamp, core.Version16, 0)
	oldView := chain.Client()
	oldView.Freeze()
	var replacementHeader core.Header
	var replacementLog core.Log
	client := &afterTransactionClient{ChainClient: oldView, after: func() error {
		replacement := oldSpec
		replacement.Tx = "replacement"
		replacement.Input = selectorInput(ccip.SelectorManualExecute16)
		headers := chain.Reorg(1, []testkit.LogSpec{replacement})
		if len(headers) != 1 {
			return fmt.Errorf("replacement block was not mined")
		}
		replacementHeader = headers[0]
		logs := chain.CanonicalLogs(core.LogFilter{Addresses: []core.Address{offRamp}}, replacementHeader.Number, replacementHeader.Number)
		if len(logs) != 1 {
			return fmt.Errorf("replacement logs = %d", len(logs))
		}
		replacementLog = logs[0]
		if _, err := pool.Exec(t.Context(), `
UPDATE message_executions SET canonical=FALSE, orphaned_at=$1, final=FALSE
WHERE chain_id=$2 AND block_hash=$3 AND log_index=$4`, baseTestTime(), seed.ChainID, oldHeader.Hash.Bytes(), oldLogs[0].LogIndex); err != nil {
			return err
		}
		id := enrichHash("replacement-message")
		_, err := pool.Exec(t.Context(), `
INSERT INTO message_executions (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp, version,
 message_id, source_selector, dest_selector, sequence_number, success, return_data,
 observed_at, observed_source)
VALUES ($1,$2,$3,$4,$5,$6,$7,'1.6',$8,1,2,1,TRUE,''::bytea,$9,'live')`, seed.ChainID,
			replacementHeader.Hash.Bytes(), replacementLog.LogIndex, replacementHeader.Number, replacementHeader.Time,
			replacementLog.TxHash.Bytes(), offRamp.Bytes(), id.Bytes(), baseTestTime())
		return err
	}}
	projector, _ := enrichmentProjector(t, pool, seed)
	if _, err := projector.EnrichOnce(t.Context(), seed.ChainID, staticPinner{client}, enrichmentLeaseManager{}, core.Lease{}); err != nil {
		t.Fatal(err)
	}
	if err := client.afterError(); err != nil {
		t.Fatal(err)
	}
	var oldState string
	if err := pool.QueryRow(t.Context(), `SELECT enrichment FROM message_executions WHERE block_hash=$1`, oldHeader.Hash.Bytes()).Scan(&oldState); err != nil {
		t.Fatal(err)
	}
	if oldState != "pending" {
		t.Fatalf("orphaned old row enrichment = %q, want pending", oldState)
	}
	if _, err := projector.EnrichOnce(t.Context(), seed.ChainID, staticPinner{chain.Client()}, enrichmentLeaseManager{}, core.Lease{}); err != nil {
		t.Fatal(err)
	}
	var newState string
	var manual *bool
	if err := pool.QueryRow(t.Context(), `SELECT enrichment, manual FROM message_executions WHERE block_hash=$1`, replacementHeader.Hash.Bytes()).Scan(&newState, &manual); err != nil {
		t.Fatal(err)
	}
	if newState != "done" || manual == nil || !*manual {
		t.Fatalf("replacement enrichment = (%q, %v), want done manual", newState, manual)
	}
}

func TestEnrichRetryAccounting(t *testing.T) {
	t.Run("not found gives up after configured attempts", func(t *testing.T) {
		pool, seed, chain, projector := oneExecutionEnrichment(t, "not-found", selectorInput(ccip.SelectorExecute16DON))
		if _, err := pool.Exec(t.Context(), `UPDATE message_executions SET tx_hash=$1`, enrichHash("missing").Bytes()); err != nil {
			t.Fatal(err)
		}
		for range 5 {
			if _, err := projector.EnrichOnce(t.Context(), seed.ChainID, staticPinner{chain.Client()}, enrichmentLeaseManager{}, core.Lease{}); err != nil {
				t.Fatal(err)
			}
		}
		assertEnrichmentState(t, pool, "unavailable", 5)
	})

	t.Run("found on third try", func(t *testing.T) {
		pool, seed, chain, projector := oneExecutionEnrichment(t, "third", selectorInput(ccip.SelectorExecute16DON))
		upstream := chain.Client()
		upstream.Fail(testkit.MethodTransactionByHash, core.E(core.KindNotFound, "script", errors.New("not visible yet")), 2)
		for range 3 {
			if _, err := projector.EnrichOnce(t.Context(), seed.ChainID, staticPinner{upstream}, enrichmentLeaseManager{}, core.Lease{}); err != nil {
				t.Fatal(err)
			}
		}
		assertEnrichmentState(t, pool, "done", 3)
	})

	t.Run("provider outage does not consume allowance", func(t *testing.T) {
		pool, seed, chain, projector := oneExecutionEnrichment(t, "outage", selectorInput(ccip.SelectorExecute16DON))
		upstream := chain.Client()
		upstream.Fail(testkit.MethodTransactionByHash, core.E(core.KindTransient, "script", errors.New("provider unavailable")), 20)
		for range 21 {
			if _, err := projector.EnrichOnce(t.Context(), seed.ChainID, staticPinner{upstream}, enrichmentLeaseManager{}, core.Lease{}); err != nil {
				t.Fatal(err)
			}
		}
		assertEnrichmentState(t, pool, "done", 1)
	})
}

func TestEnrichFenceAndCancellation(t *testing.T) {
	t.Run("lost lease writes nothing", func(t *testing.T) {
		pool, seed, chain, projector := oneExecutionEnrichment(t, "fenced", selectorInput(ccip.SelectorExecute16DON))
		_, err := projector.EnrichOnce(t.Context(), seed.ChainID, staticPinner{chain.Client()}, enrichmentLeaseManager{checkErr: core.ErrFenced}, core.Lease{})
		if !errors.Is(err, core.ErrFenced) {
			t.Fatalf("EnrichOnce error = %v, want ErrFenced", err)
		}
		assertEnrichmentState(t, pool, "pending", 0)
	})

	t.Run("cancellation joins fetches", func(t *testing.T) {
		_, seed, chain, projector := oneExecutionEnrichment(t, "cancel", selectorInput(ccip.SelectorExecute16DON))
		client := &blockingTransactionClient{ChainClient: chain.Client(), started: make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := projector.EnrichOnce(ctx, seed.ChainID, staticPinner{client}, enrichmentLeaseManager{}, core.Lease{})
			done <- err
		}()
		<-client.started
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("EnrichOnce cancellation = %v", err)
		}
		if client.active() != 0 {
			t.Fatalf("active transaction fetches = %d", client.active())
		}
	})
}

func TestEnrichPendingPlanAndBoundedLargePass(t *testing.T) {
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 705, Selector: 9705, Name: "enrich-large"})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed("large enrichment"))
	offRamp, from := testAddress(71), testAddress(72)
	header, logs := chain.MineBlock(testkit.LogSpec{Address: offRamp, Tx: "shared", From: from, To: &offRamp,
		Input: selectorInput(ccip.SelectorExecute16DON)})
	const count = 2_048
	if _, err := pool.Exec(t.Context(), `
INSERT INTO message_executions (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp, version,
 message_id, source_selector, dest_selector, sequence_number, success, return_data,
 observed_at, observed_source)
SELECT $1, $2, n, $3, $4, $5, $6, '1.6', $10,
       1, $7, n, TRUE, ''::bytea, $8, 'live'
FROM generate_series(0, $9 - 1) n`, seed.ChainID, header.Hash.Bytes(), header.Number, header.Time, logs[0].TxHash.Bytes(),
		offRamp.Bytes(), seed.Selector.String(), time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC), count,
		enrichHash("large-message").Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `ANALYZE message_executions`); err != nil {
		t.Fatal(err)
	}
	var plan string
	planRows, err := pool.Query(t.Context(), `EXPLAIN (COSTS OFF)
SELECT block_number, block_hash, log_index, tx_hash, offramp, version, enrich_attempts
FROM message_executions
WHERE chain_id = $1 AND canonical AND enrichment = 'pending'
ORDER BY block_number, log_index LIMIT 128`, seed.ChainID)
	if err != nil {
		t.Fatal(err)
	}
	for planRows.Next() {
		var line string
		if err := planRows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan += line + "\n"
	}
	planRows.Close()
	if !strings.Contains(plan, "message_executions_enrich") {
		t.Fatalf("pending query plan did not use enrichment index:\n%s", plan)
	}
	projector, _ := enrichmentProjector(t, pool, seed)
	worked, err := projector.EnrichOnce(t.Context(), seed.ChainID, testkit.NewPinner(chain.Client()), enrichmentLeaseManager{}, core.Lease{})
	if err != nil || worked != count {
		t.Fatalf("large EnrichOnce = (%d, %v), want (%d, nil)", worked, err, count)
	}
	var remaining int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM message_executions WHERE enrichment='pending'`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("pending executions = %d", remaining)
	}
	t.Logf("pending query plan:\n%s", plan)
}

func TestExecutedBeforeReadyCountsOnlyFirstAttempt(t *testing.T) {
	pool := testkit.NewDB(t)
	source := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 706, Selector: 9706, Name: "counter-source"})
	dest := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 707, Selector: 9707, Name: "counter-dest"})
	history, err := synth.GenerateHistory(706, synth.HistoryConfig{Config: synth.Config{
		SourceChain: source.ChainID, DestinationChain: dest.ChainID, SourceSelector: source.Selector,
		DestinationSelector: dest.Selector, OnRamp: testAddress(81), OffRamp: testAddress(82),
	}, Version: core.Version20, IncludeFailure: true, IncludeSuccess: true})
	if err != nil {
		t.Fatal(err)
	}
	normalizeHistory(&history)
	registry := prometheus.NewRegistry()
	projector, err := New(Config{}, []Chain{{ID: source.ChainID, Selector: source.Selector, Name: source.Name},
		{ID: dest.ChainID, Selector: dest.Selector, Name: dest.Name}}, pool, recordingIncidents{}, core.SystemClock{}, registry)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	projectChange(t, pool, projector, core.Change{ChainID: source.ChainID, At: base,
		Batch: &core.LogBatch{ChainID: source.ChainID, Logs: []core.Log{history.Send.Log}, Source: core.SourceLive}})
	for i, execution := range history.Executions {
		projectChange(t, pool, projector, core.Change{ChainID: dest.ChainID, At: base.Add(time.Duration(i+1) * time.Minute),
			Batch: &core.LogBatch{ChainID: dest.ChainID, Logs: []core.Log{execution.Log}, Source: core.SourceLive}})
	}
	if got := counterTotal(t, registry, "sentinel_messages_executed_before_ready_total"); got != 1 {
		t.Fatalf("executed-before-ready counter = %v, want 1", got)
	}
}

type blockingTransactionClient struct {
	core.ChainClient
	started chan struct{}
	mu      sync.Mutex
	count   int
}

type fixedTransactionClient struct {
	core.ChainClient
	tx core.Transaction
}

func (c *fixedTransactionClient) TransactionByHash(context.Context, core.Hash) (core.Transaction, error) {
	return c.tx, nil
}

type afterTransactionClient struct {
	core.ChainClient
	after func() error
	once  sync.Once
	err   error
}

func (c *afterTransactionClient) TransactionByHash(ctx context.Context, hash core.Hash) (core.Transaction, error) {
	tx, err := c.ChainClient.TransactionByHash(ctx, hash)
	if err != nil {
		return core.Transaction{}, err
	}
	c.once.Do(func() { c.err = c.after() })
	return tx, nil
}

func (c *afterTransactionClient) afterError() error { return c.err }

func (c *blockingTransactionClient) TransactionByHash(ctx context.Context, _ core.Hash) (core.Transaction, error) {
	c.mu.Lock()
	c.count++
	c.mu.Unlock()
	select {
	case <-c.started:
	default:
		close(c.started)
	}
	<-ctx.Done()
	c.mu.Lock()
	c.count--
	c.mu.Unlock()
	return core.Transaction{}, ctx.Err()
}

func (c *blockingTransactionClient) active() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count
}

func enrichmentProjector(t *testing.T, pool *pgxpool.Pool, seed testkit.ChainSeed) (*Projector, *prometheus.Registry) {
	t.Helper()
	registry := prometheus.NewRegistry()
	projector, err := New(Config{}, []Chain{{ID: seed.ChainID, Selector: seed.Selector, Name: seed.Name}}, pool,
		recordingIncidents{}, testkit.NewClock(time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)), registry)
	if err != nil {
		t.Fatal(err)
	}
	return projector, registry
}

func oneExecutionEnrichment(t *testing.T, name string, input []byte) (*pgxpool.Pool, testkit.ChainSeed, *testkit.Chain, *Projector) {
	t.Helper()
	pool := testkit.NewDB(t)
	seed := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: core.ChainID(800 + len(name)), Selector: core.ChainSelector(9800 + len(name)), Name: "enrich-" + name})
	chain := testkit.NewChain(t, seed.ChainID, testkit.WithSeed(name))
	offRamp, from := testAddress(61), testAddress(62)
	header, logs := chain.MineBlock(testkit.LogSpec{Address: offRamp, Tx: name, From: from, To: &offRamp, Input: input})
	insertExecutionRow(t, pool, seed.ChainID, header, logs[0], offRamp, core.Version16, 0)
	projector, _ := enrichmentProjector(t, pool, seed)
	return pool, seed, chain, projector
}

func insertExecutionRow(t *testing.T, pool *pgxpool.Pool, chainID core.ChainID, header core.Header, log core.Log, offRamp core.Address, version core.MessageVersion, n int) {
	t.Helper()
	id := enrichHash(fmt.Sprintf("message-%d", n))
	if _, err := pool.Exec(t.Context(), `
INSERT INTO message_executions (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp, version,
 message_id, source_selector, dest_selector, sequence_number, success, return_data,
 observed_at, observed_source)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,1,2,$10,TRUE,$11,$12,'live')`, chainID, header.Hash.Bytes(), log.LogIndex,
		header.Number, header.Time, log.TxHash.Bytes(), offRamp.Bytes(), version, id.Bytes(), n, []byte(logSpecName(log, n)),
		time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
}

func logSpecName(_ core.Log, n int) string {
	names := []string{"don16", "manual16", "direct20", "direct20_override", "through_contract20", "other_selector20"}
	if n >= 0 && n < len(names) {
		return names[n]
	}
	return fmt.Sprintf("execution-%d", n)
}

func assertEnrichmentState(t *testing.T, pool *pgxpool.Pool, wantState string, wantAttempts int) {
	t.Helper()
	var state string
	var attempts int
	if err := pool.QueryRow(t.Context(), `SELECT enrichment, enrich_attempts FROM message_executions`).Scan(&state, &attempts); err != nil {
		t.Fatal(err)
	}
	if state != wantState || attempts != wantAttempts {
		t.Fatalf("enrichment state = (%q, %d), want (%q, %d)", state, attempts, wantState, wantAttempts)
	}
}

func enrichHash(value string) core.Hash { return sha256.Sum256([]byte(value)) }

func selectorInput(selector uint32) []byte {
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, selector)
	return data
}

func execute20Input(verifiers []core.Address, gas uint32) []byte {
	message := abiBytes([]byte{1})
	addresses := make([]byte, 32+32*len(verifiers))
	putWord(addresses[:32], uint64(len(verifiers)))
	for i, verifier := range verifiers {
		copy(addresses[32+i*32+12:32+(i+1)*32], verifier[:])
	}
	results := make([]byte, 32)
	offsetMessage := 4 * 32
	offsetAddresses := offsetMessage + len(message)
	offsetResults := offsetAddresses + len(addresses)
	head := make([]byte, 4*32)
	putWord(head[0:32], uint64(offsetMessage))
	putWord(head[32:64], uint64(offsetAddresses))
	putWord(head[64:96], uint64(offsetResults))
	putWord(head[96:128], uint64(gas))
	return append(selectorInput(ccip.SelectorExecute20), append(head, append(message, append(addresses, results...)...)...)...)
}

func abiBytes(value []byte) []byte {
	result := make([]byte, 32+((len(value)+31)/32)*32)
	putWord(result[:32], uint64(len(value)))
	copy(result[32:], value)
	return result
}

func putWord(dst []byte, value uint64) { binary.BigEndian.PutUint64(dst[24:32], value) }

func baseTestTime() time.Time { return time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC) }
