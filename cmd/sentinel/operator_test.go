package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/ingest"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit/faultproxy"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit/rpcserver"
)

const (
	operatorChainID  = core.ChainID(111)
	operatorSelector = core.ChainSelector(1111)
)

type operatorProvider struct {
	name string
	url  string
}

type operatorFixture struct {
	t           *testing.T
	pool        *pgxpool.Pool
	databaseURL string
	path        string
	env         config.Env
	configured  *config.Config
	chain       *testkit.Chain
	upstream    *testkit.Upstream
	server      *rpcserver.Server
	headers     map[uint64]core.Header
	logs        map[uint64]core.Log
	sendID      core.Hash
}

func newOperatorFixture(t *testing.T, providers ...operatorProvider) *operatorFixture {
	t.Helper()
	pool, databaseURL := testkit.NewDBURL(t)
	chain := testkit.NewChain(t, operatorChainID, testkit.WithSeed(t.Name()), testkit.WithBlockTime(time.Second))
	history, err := synth.GenerateHistory(741, synth.HistoryConfig{
		Config: synth.Config{
			SourceChain: operatorChainID, DestinationChain: 222,
			SourceSelector: operatorSelector, DestinationSelector: 2222,
			OnRamp: testAddress(2), OffRamp: testAddress(3),
		},
		Version: core.Version20,
	})
	if err != nil {
		t.Fatal(err)
	}
	send, ok := history.Send.Event.(ccip.Send)
	if !ok {
		t.Fatalf("synthetic send type = %T", history.Send.Event)
	}
	headers := make(map[uint64]core.Header)
	logs := make(map[uint64]core.Log)
	headers[0], _ = chain.HeaderAt(0)
	for number := uint64(1); number <= 5; number++ {
		spec := testkit.LogSpec{
			Address: testAddress(byte(10 + number)),
			Topics:  []core.Hash{testHash(fmt.Sprintf("topic-%d", number))},
			Data:    []byte{byte(number)}, Tx: fmt.Sprintf("tx-%d", number),
		}
		if number == 4 {
			spec = testkit.LogSpec{
				Address: history.Send.Log.Address, Topics: history.Send.Log.Topics,
				Data: history.Send.Log.Data, Tx: "send",
			}
		}
		header, mined := chain.MineBlock(spec)
		headers[number] = header
		logs[number] = mined[0]
	}
	chain.SetFinalized(5)
	upstream := chain.Client()
	server := rpcserver.New(t, upstream, rpcserver.WithBlockTimestamps())
	if len(providers) == 0 {
		providers = []operatorProvider{{name: "first", url: server.URL()}}
	}
	env := valuesEnv(map[string]string{"OPERATOR_DATABASE_URL": databaseURL})
	path := writeOperatorConfig(t, providers)
	configured, err := config.Load(path, env)
	if err != nil {
		t.Fatal(err)
	}
	configuredAt := time.Date(2026, 12, 27, 11, 0, 0, 0, time.UTC)
	if err := syncConfiguredChains(context.Background(), pool, configured, false, configuredAt); err != nil {
		t.Fatal(err)
	}
	return &operatorFixture{
		t: t, pool: pool, databaseURL: databaseURL, path: path, env: env, configured: configured,
		chain: chain, upstream: upstream, server: server, headers: headers, logs: logs, sendID: send.MessageID,
	}
}

type holdAfterResolveStore struct {
	core.IncidentStore
	hold func()
	once sync.Once
}

func (s *holdAfterResolveStore) Resolve(
	ctx context.Context,
	tx pgx.Tx,
	kind core.IncidentKind,
	key string,
	resolution core.IncidentResolution,
	at time.Time,
) (bool, error) {
	resolved, err := s.IncidentStore.Resolve(ctx, tx, kind, key, resolution, at)
	if err == nil {
		s.once.Do(s.hold)
	}
	return resolved, err
}

func resumeWithHeldCommit(proxy *faultproxy.Proxy) resumeChainFunc {
	return func(
		ctx context.Context,
		pool *pgxpool.Pool,
		chain core.ChainID,
		rewindTo *uint64,
		leases core.LeaseManager,
		window core.BlockWindowWriter,
		incidents core.IncidentStore,
		sink core.LogSink,
		client core.ChainClient,
		clock core.Clock,
		registry prometheus.Registerer,
	) error {
		return ingest.ResumeChain(
			ctx, pool, chain, rewindTo, leases, window,
			&holdAfterResolveStore{IncidentStore: incidents, hold: proxy.HoldToClient},
			sink, client, clock, registry,
		)
	}
}

func writeOperatorConfig(t *testing.T, providers []operatorProvider) string {
	t.Helper()
	var configuredProviders strings.Builder
	for _, provider := range providers {
		_, _ = fmt.Fprintf(&configuredProviders, "      - {name: %s, url: %s}\n", provider.name, provider.url)
	}
	contents := fmt.Sprintf(`database:
  urlEnv: OPERATOR_DATABASE_URL
  maxConns: 8
log: {level: error, format: text}
rpc:
  timeout: 100ms
  maxAttempts: 1
  ratePerSecond: 1000
  burst: 1000
  maxConcurrency: 4
  maxBatch: 10
  statusWindow: 1s
chain: {walkBatchSize: 2}
coord:
  leaseTTL: 30s
  standbyInterval: 10ms
  txStatementTimeout: 2s
lifecycle:
  maxObservationGap: 1s
chains:
  - name: local-a
    chainId: 111
    selector: "1111"
    networkType: local
    dataSource: simulated
    finality: {mode: tag}
    router: "0x0000000000000000000000000000000000000001"
    pollInterval: 100ms
    liveLagBlocks: 2
    headStallAfter: 0s
    expectedFinality: 1s
    start: {block: 0}
    providers:
%s`, configuredProviders.String())
	path := filepath.Join(t.TempDir(), "operator.yaml")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func (f *operatorFixture) app(output *bytes.Buffer) application {
	return application{
		stdout: output, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: f.env,
	}
}

func (f *operatorFixture) seedPosition(haltKind string, withDerived bool) {
	f.t.Helper()
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	metrics := newSharedRegistry()
	logger, err := configuredLogger(f.configured.Log, &bytes.Buffer{})
	if err != nil {
		f.t.Fatal(err)
	}
	runtime, err := f.app(&bytes.Buffer{}).newIngestionRuntime(f.configured, f.pool, metrics, logger)
	if err != nil {
		f.t.Fatal(err)
	}
	err = store.InTx(context.Background(), f.pool, func(tx pgx.Tx) error {
		safe := f.headers[5].Ref()
		if err := runtime.window.SetPosition(context.Background(), tx, core.PositionUpdate{
			ChainID: operatorChainID, ObservedAt: now,
			Head: f.headers[5], Safe: &safe, Finalized: f.headers[5],
		}); err != nil {
			return err
		}
		status := core.ChainLive
		reason := ""
		cursorStatus := "active"
		var storedHalt any
		if haltKind != "" {
			status = core.ChainHalted
			reason = "operator test halt"
			cursorStatus = "halted"
			storedHalt = haltKind
		}
		if err := runtime.window.SetStatus(
			context.Background(), tx, operatorChainID, status, reason, now,
		); err != nil {
			return err
		}
		filterHash := sha256.Sum256([]byte("operator-filter"))
		if _, err := tx.Exec(context.Background(), `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
to_block, next_block, status, halt_kind, status_reason, created_at, updated_at
) VALUES ($1, 'live', 'live', $2, '{"addresses":[],"topic0":[]}', 0, $3,
NULL, 6, $4, $5, $6, $7, $7)`, operatorChainID, filterHash[:], f.headers[0].Time,
			cursorStatus, storedHalt, nullableString(reason), now); err != nil {
			return err
		}
		for number := uint64(1); number <= 5; number++ {
			if err := insertOperatorRawLog(context.Background(), tx, f.logs[number], now); err != nil {
				return err
			}
		}
		if withDerived {
			log := f.logs[4]
			if err := runtime.sink.Project(context.Background(), tx, core.Change{
				ChainID: operatorChainID, At: now,
				Batch: &core.LogBatch{
					ChainID: operatorChainID, Range: core.BlockRange{From: 4, To: 4},
					Logs: []core.Log{log}, Source: core.SourceLive, ObservedAt: now,
					FinalizedKnown: true, FinalizedNumber: 5, HeadTime: f.headers[5].Time,
				},
			}); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(context.Background(), `INSERT INTO leases (
name, holder, fencing_token, acquired_at, renewed_at, expires_at
) VALUES ($1, 'running-service', 7, $2, $2, $3)`,
			"ingest/"+operatorChainID.String(), now, now.Add(time.Hour)); err != nil {
			return err
		}
		if haltKind != "" {
			kind := string(core.IncidentReorgBeyondFinality)
			if haltKind == "range_failed" {
				kind = string(core.IncidentChainHalted)
			}
			if _, err := tx.Exec(context.Background(), `INSERT INTO incidents (
kind, dedup_key, severity, status, title, summary, provenance, data_source,
chain_id, evidence, opened_at, updated_at
) VALUES ($1, $2, 'critical', 'open', 'halted', 'halted', 'observed',
'simulated', $3, '[]', $4, $4)`, kind, operatorChainID.String(), operatorChainID, now); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		f.t.Fatal(err)
	}
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func insertOperatorRawLog(ctx context.Context, tx pgx.Tx, log core.Log, at time.Time) error {
	topics := make([][]byte, len(log.Topics))
	for index, topic := range log.Topics {
		topics[index] = topic.Bytes()
	}
	var topic0 any
	if len(log.Topics) != 0 {
		topic0 = log.Topics[0].Bytes()
	}
	_, err := tx.Exec(ctx, `INSERT INTO raw_logs (
chain_id, block_hash, log_index, block_number, block_time, tx_hash, tx_index,
address, topic0, topics, data, canonical, source, ingested_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, TRUE, 'live', $12)`,
		log.ChainID, log.BlockHash.Bytes(), log.LogIndex, log.BlockNumber, log.BlockTime,
		log.TxHash.Bytes(), log.TxIndex, log.Address.Bytes(), topic0, topics, log.Data, at)
	return err
}

func testHash(value string) core.Hash { return sha256.Sum256([]byte(value)) }

func testAddress(value byte) core.Address {
	var result core.Address
	result[len(result)-1] = value
	return result
}

func TestPrintInspectionEvidence(t *testing.T) {
	finalized := core.BlockRef{Number: 5, Hash: testHash("finalized")}
	agreementAtFinalized := core.BlockRef{Number: 5, Hash: testHash("agreement-finalized")}
	agreementBelow := core.BlockRef{Number: 4, Hash: testHash("agreement-below")}
	mismatch := core.BlockRef{Number: 5, Hash: testHash("mismatch")}
	tests := []struct {
		name   string
		result ingest.InspectResult
		want   string
	}{
		{
			name: "agreement at finalized block",
			result: ingest.InspectResult{
				State: ingest.InspectDetermined, Provider: "second",
				RecordedFinalized: &finalized, Agreement: &agreementAtFinalized,
			},
			want: fmt.Sprintf("chain=local-a\nprovider=second\nstate=determined\n"+
				"recorded_finalized_block=5\nagreement_block=5\nagreement_hash=%s\n"+
				"Evidence supports resume without a rewind.\n", agreementAtFinalized.Hash.Hex()),
		},
		{
			name: "agreement below with mismatch",
			result: ingest.InspectResult{
				State: ingest.InspectDetermined, Provider: "second",
				RecordedFinalized: &finalized, Agreement: &agreementBelow, FirstMismatch: &mismatch,
			},
			want: fmt.Sprintf("chain=local-a\nprovider=second\nstate=determined\n"+
				"recorded_finalized_block=5\nagreement_block=4\nagreement_hash=%s\n"+
				"mismatch_block=5\nmismatch_stored_hash=%s\nEvidence supports --rewind-to 4.\n",
				agreementBelow.Hash.Hex(), mismatch.Hash.Hex()),
		},
		{
			name: "agreement below without mismatch",
			result: ingest.InspectResult{
				State: ingest.InspectDetermined, Provider: "second",
				RecordedFinalized: &finalized, Agreement: &agreementBelow,
			},
			want: fmt.Sprintf("chain=local-a\nprovider=second\nstate=determined\n"+
				"recorded_finalized_block=5\nagreement_block=4\nagreement_hash=%s\n"+
				"Evidence supports --rewind-to 4.\n", agreementBelow.Hash.Hex()),
		},
		{
			name: "no agreement",
			result: ingest.InspectResult{
				State: ingest.InspectUndetermined, Provider: "second",
				RecordedFinalized: &finalized, Reason: "no stored block agrees with the provider",
			},
			want: "chain=local-a\nprovider=second\nstate=undetermined\n" +
				"recorded_finalized_block=5\nreason=no stored block agrees with the provider\n" +
				"The available evidence supports no conclusion and no --rewind-to block.\n",
		},
		{
			name: "no position",
			result: ingest.InspectResult{
				State: ingest.InspectUndetermined, Provider: "second", Reason: "the chain has no recorded position",
			},
			want: "chain=local-a\nprovider=second\nstate=undetermined\n" +
				"recorded_finalized_block=none\nreason=the chain has no recorded position\n" +
				"The available evidence supports no conclusion and no --rewind-to block.\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			app := application{stdout: &output}
			if err := app.printInspection("local-a", test.result); err != nil {
				t.Fatal(err)
			}
			if output.String() != test.want {
				t.Fatalf("inspection output = %q, want %q", output.String(), test.want)
			}
		})
	}
}

func TestChainInspectNoPositionAndDeterminedOutput(t *testing.T) {
	t.Run("no position", func(t *testing.T) {
		f := newOperatorFixture(t)
		var output bytes.Buffer
		err := f.app(&output).execute(context.Background(), []string{
			"chain", "inspect", "--config", f.path, "--chain", "local-a",
		})
		if err != nil {
			t.Fatal(err)
		}
		want := "chain=local-a\nprovider=first\nstate=undetermined\n" +
			"recorded_finalized_block=none\nreason=the chain has no recorded position\n" +
			"The available evidence supports no conclusion and no --rewind-to block.\n"
		if output.String() != want {
			t.Fatalf("inspect output = %q, want %q", output.String(), want)
		}
	})

	t.Run("agreement without mismatch", func(t *testing.T) {
		f := newOperatorFixture(t)
		f.seedPosition("finality_violation", false)
		var output bytes.Buffer
		if err := f.app(&output).execute(context.Background(), []string{
			"chain", "inspect", "--config", f.path, "--chain", "local-a",
		}); err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("chain=local-a\nprovider=first\nstate=determined\n"+
			"recorded_finalized_block=5\nagreement_block=5\nagreement_hash=%s\n"+
			"Evidence supports resume without a rewind.\n", f.headers[5].Hash.Hex())
		if output.String() != want {
			t.Fatalf("inspect output = %q, want %q", output.String(), want)
		}
	})

	t.Run("agreement and mismatch", func(t *testing.T) {
		f := newOperatorFixture(t)
		f.seedPosition("finality_violation", false)
		f.chain.ReorgFinalized(2, nil, nil)
		var output bytes.Buffer
		if err := f.app(&output).execute(context.Background(), []string{
			"chain", "inspect", "--config", f.path, "--chain", "local-a",
		}); err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("chain=local-a\nprovider=first\nstate=determined\n"+
			"recorded_finalized_block=5\nagreement_block=3\nagreement_hash=%s\n"+
			"mismatch_block=4\nmismatch_stored_hash=%s\nEvidence supports --rewind-to 3.\n",
			f.headers[3].Hash.Hex(), f.headers[4].Hash.Hex())
		if output.String() != want {
			t.Fatalf("inspect output = %q, want %q", output.String(), want)
		}
	})

	t.Run("finalized block without log", func(t *testing.T) {
		f := newOperatorFixture(t)
		f.seedPosition("finality_violation", false)
		if _, err := f.pool.Exec(context.Background(), `DELETE FROM raw_logs
WHERE chain_id = $1 AND block_number = 5`, operatorChainID); err != nil {
			t.Fatal(err)
		}
		f.chain.ReorgFinalized(1, nil)
		var output bytes.Buffer
		if err := f.app(&output).execute(context.Background(), []string{
			"chain", "inspect", "--config", f.path, "--chain", "local-a",
		}); err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("chain=local-a\nprovider=first\nstate=determined\n"+
			"recorded_finalized_block=5\nagreement_block=4\nagreement_hash=%s\n"+
			"mismatch_block=5\nmismatch_stored_hash=%s\nEvidence supports --rewind-to 4.\n",
			f.headers[4].Hash.Hex(), f.headers[5].Hash.Hex())
		if output.String() != want {
			t.Fatalf("inspect empty-finalized output = %q, want %q", output.String(), want)
		}
	})

	t.Run("no agreement still prints first mismatch", func(t *testing.T) {
		f := newOperatorFixture(t)
		f.seedPosition("finality_violation", false)
		f.chain.ReorgFinalized(5, nil, nil, nil, nil, nil)
		var output bytes.Buffer
		if err := f.app(&output).execute(context.Background(), []string{
			"chain", "inspect", "--config", f.path, "--chain", "local-a",
		}); err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("chain=local-a\nprovider=first\nstate=undetermined\n"+
			"recorded_finalized_block=5\nmismatch_block=5\nmismatch_stored_hash=%s\n"+
			"reason=no stored block agrees with the provider\n"+
			"The available evidence supports no conclusion and no --rewind-to block.\n",
			f.headers[5].Hash.Hex())
		if output.String() != want {
			t.Fatalf("inspect no-agreement output = %q, want %q", output.String(), want)
		}
	})

	t.Run("self-contradicting finalized record", func(t *testing.T) {
		f := newOperatorFixture(t)
		f.seedPosition("finality_violation", false)
		contradictory := testHash("contradictory-finalized-log")
		if _, err := f.pool.Exec(context.Background(), `UPDATE raw_logs
SET block_hash = $2 WHERE chain_id = $1 AND block_number = 5`,
			operatorChainID, contradictory.Bytes()); err != nil {
			t.Fatal(err)
		}
		var output bytes.Buffer
		if err := f.app(&output).execute(context.Background(), []string{
			"chain", "inspect", "--config", f.path, "--chain", "local-a",
		}); err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("chain=local-a\nprovider=first\nstate=undetermined\n"+
			"recorded_finalized_block=5\nreason=stored canonical log block at finalized height 5 has hash %s, not recorded finalized hash %s\n"+
			"The available evidence supports no conclusion and no --rewind-to block.\n",
			contradictory.Hex(), f.headers[5].Hash.Hex())
		if output.String() != want {
			t.Fatalf("inspect contradictory output = %q, want %q", output.String(), want)
		}
	})
}

func TestChainResumeRangeFailureUsesOperationBehavior(t *testing.T) {
	f := newOperatorFixture(t, operatorProvider{name: "offline", url: "http://127.0.0.1:1"})
	f.seedPosition("range_failed", false)
	var output bytes.Buffer
	if err := f.app(&output).execute(context.Background(), []string{
		"chain", "resume", "--config", f.path, "--chain", "local-a",
	}); err != nil {
		t.Fatal(err)
	}
	if want := "chain=local-a stream=live resumed\n"; output.String() != want {
		t.Fatalf("range-failed resume output = %q, want %q", output.String(), want)
	}
	var cursor, incident string
	if err := f.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, operatorChainID).Scan(&cursor); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(context.Background(), `SELECT status FROM incidents
WHERE kind = 'chain_halted' AND dedup_key = $1`, operatorChainID.String()).Scan(&incident); err != nil {
		t.Fatal(err)
	}
	if cursor != "active" || incident != "resolved" {
		t.Fatalf("range-failed resume cursor/incident = %s/%s", cursor, incident)
	}
}

func TestChainInspectPinsSelectedProviderAndWritesNothing(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		http.Error(response, "unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(bad.Close)
	f := newOperatorFixture(t)
	f.path = writeOperatorConfig(t, []operatorProvider{
		{name: "unreachable", url: bad.URL},
		{name: "working", url: f.server.URL()},
	})
	configured, err := config.Load(f.path, f.env)
	if err != nil {
		t.Fatal(err)
	}
	f.configured = configured
	f.seedPosition("finality_violation", false)
	before := operatorDigest(t, f.pool)
	var output bytes.Buffer
	if err := f.app(&output).execute(context.Background(), []string{
		"chain", "inspect", "--config", f.path, "--chain", "local-a",
	}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "provider=unreachable\nstate=undetermined\n") {
		t.Fatalf("default-provider output = %q", output.String())
	}
	if calls := f.upstream.Calls(); len(calls) != 0 {
		t.Fatalf("default inspection failed over to working provider: %v", calls)
	}
	if after := operatorDigest(t, f.pool); after != before {
		t.Fatalf("inspect changed state\nbefore: %s\nafter:  %s", before, after)
	}

	output.Reset()
	if err := f.app(&output).execute(context.Background(), []string{
		"chain", "inspect", "--config", f.path, "--chain", "local-a", "--provider", "working",
	}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "provider=working\nstate=determined\n") {
		t.Fatalf("named-provider output = %q", output.String())
	}
	if len(f.upstream.Calls()) == 0 {
		t.Fatal("named provider received no request")
	}

	err = f.app(&bytes.Buffer{}).execute(context.Background(), []string{
		"chain", "inspect", "--config", f.path, "--chain", "local-a", "--provider", "missing",
	})
	if err == nil || err.Error() != `provider "missing" is not configured for chain "local-a"; available providers: unreachable, working` {
		t.Fatalf("unknown provider error = %v", err)
	}
}

func TestChainResumeWithoutRewindIsAtomicAndMakesNoProviderCall(t *testing.T) {
	f := newOperatorFixture(t, operatorProvider{name: "offline", url: "http://127.0.0.1:1"})
	f.seedPosition("finality_violation", false)
	var output bytes.Buffer
	if err := f.app(&output).execute(context.Background(), []string{
		"chain", "resume", "--config", f.path, "--chain", "local-a",
	}); err != nil {
		t.Fatal(err)
	}
	if want := "chain=local-a stream=live resumed\n"; output.String() != want {
		t.Fatalf("resume output = %q, want %q", output.String(), want)
	}
	var cursor, incident, chainStatus string
	var token int64
	if err := f.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, operatorChainID).Scan(&cursor); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(context.Background(), `SELECT status FROM incidents
WHERE kind = 'reorg_beyond_finality' AND dedup_key = $1`, operatorChainID.String()).Scan(&incident); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(context.Background(), `SELECT status FROM chain_state
WHERE chain_id = $1`, operatorChainID).Scan(&chainStatus); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(context.Background(), `SELECT fencing_token FROM leases
WHERE name = $1`, "ingest/"+operatorChainID.String()).Scan(&token); err != nil {
		t.Fatal(err)
	}
	if cursor != "active" || incident != "resolved" || chainStatus != "syncing" || token != 8 {
		t.Fatalf("resume state cursor/incident/chain/token = %s/%s/%s/%d", cursor, incident, chainStatus, token)
	}
}

func TestChainResumeRefusalRollsBackLeaseAndRows(t *testing.T) {
	f := newOperatorFixture(t)
	f.seedPosition("", false)
	before := operatorDigest(t, f.pool)
	err := f.app(&bytes.Buffer{}).execute(context.Background(), []string{
		"chain", "resume", "--config", f.path, "--chain", "local-a",
	})
	want := "chain local-a live stream resume refused: ingest.resume: invalid_request: live stream is not halted; nothing was changed"
	if err == nil || err.Error() != want {
		t.Fatalf("resume active error = %v, want %q", err, want)
	}
	if after := operatorDigest(t, f.pool); after != before {
		t.Fatalf("refused resume changed state\nbefore: %s\nafter:  %s", before, after)
	}
}

func TestChainResumeRewindUsesLifecycleSinkAndResetsStreams(t *testing.T) {
	f := newOperatorFixture(t)
	f.seedPosition("finality_violation", true)
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	insertBackfill := func(stream string, from, to, next uint64, status string) {
		t.Helper()
		filterHash := sha256.Sum256([]byte(stream))
		var halt any
		if status == "halted" {
			halt = "range_failed"
		}
		_, err := f.pool.Exec(context.Background(), `INSERT INTO ingest_cursors (
chain_id, stream, kind, filter_hash, filter, from_block, created_head_time,
to_block, next_block, status, halt_kind, status_reason, created_at, updated_at
) VALUES ($1, $2, 'backfill', $3, '{"addresses":[],"topic0":[]}', $4, $5,
$6, $7, $8, $9, $10, $11, $11)`, operatorChainID, stream, filterHash[:], from,
			f.headers[5].Time, to, next, status, halt, nullableString("halted"), now)
		if err != nil {
			t.Fatal(err)
		}
	}
	insertBackfill("backfill/above", 4, 5, 6, "halted")
	insertBackfill("backfill/across", 2, 4, 5, "complete")
	insertBackfill("backfill/below", 1, 3, 4, "complete")
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO incidents (
kind, dedup_key, severity, status, title, summary, provenance, data_source,
chain_id, evidence, opened_at, updated_at
) VALUES ('chain_halted', $1, 'warning', 'open', 'halted', 'halted', 'observed',
'simulated', $2, '[]', $3, $3)`, operatorChainID.String()+"/backfill/above", operatorChainID, now); err != nil {
		t.Fatal(err)
	}

	var output bytes.Buffer
	if err := f.app(&output).execute(context.Background(), []string{
		"chain", "resume", "--config", f.path, "--chain", "local-a", "--rewind-to", "3",
	}); err != nil {
		t.Fatal(err)
	}
	if want := "chain=local-a stream=live rewound_to=3 cursor_next_block=4 resumed\n"; output.String() != want {
		t.Fatalf("rewind output = %q, want %q", output.String(), want)
	}
	var canonicalRaw, canonicalSend, messageReorged int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND canonical AND block_number > 3`, operatorChainID).Scan(&canonicalRaw); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM message_sends
WHERE chain_id = $1 AND canonical AND block_number > 3`, operatorChainID).Scan(&canonicalSend); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM messages
WHERE message_id = $1 AND reorged`, f.sendID.Bytes()).Scan(&messageReorged); err != nil {
		t.Fatal(err)
	}
	var next uint64
	var safe, finalized *uint64
	if err := f.pool.QueryRow(context.Background(), `SELECT c.next_block, s.safe_number, s.finalized_number
FROM ingest_cursors c JOIN chain_state s USING (chain_id)
WHERE c.chain_id = $1 AND c.stream = 'live'`, operatorChainID).Scan(&next, &safe, &finalized); err != nil {
		t.Fatal(err)
	}
	if canonicalRaw != 0 || canonicalSend != 0 || messageReorged != 1 || next != 4 || safe != nil || finalized != nil {
		t.Fatalf("rewind raw/send/message/next/safe/finalized = %d/%d/%d/%d/%v/%v",
			canonicalRaw, canonicalSend, messageReorged, next, safe, finalized)
	}
	rows, err := f.pool.Query(context.Background(), `SELECT stream, next_block, status
FROM ingest_cursors WHERE chain_id = $1 AND kind = 'backfill' ORDER BY stream`, operatorChainID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var stream, status string
		var streamNext uint64
		if err := rows.Scan(&stream, &streamNext, &status); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%s:%d:%s", stream, streamNext, status))
	}
	want := []string{
		"backfill/above:4:active", "backfill/across:4:active", "backfill/below:4:complete",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("backfills = %v, want %v", got, want)
	}
	var backfillIncident string
	if err := f.pool.QueryRow(context.Background(), `SELECT status FROM incidents
WHERE kind = 'chain_halted' AND dedup_key = $1`,
		operatorChainID.String()+"/backfill/above").Scan(&backfillIncident); err != nil {
		t.Fatal(err)
	}
	if backfillIncident != "resolved" {
		t.Fatalf("affected backfill incident = %s, want resolved", backfillIncident)
	}
}

func TestChainResumeRewindZeroAndRefusals(t *testing.T) {
	t.Run("zero is present", func(t *testing.T) {
		f := newOperatorFixture(t)
		f.seedPosition("finality_violation", false)
		var output bytes.Buffer
		if err := f.app(&output).execute(context.Background(), []string{
			"chain", "resume", "--config", f.path, "--chain", "local-a", "--rewind-to", "0",
		}); err != nil {
			t.Fatal(err)
		}
		if want := "chain=local-a stream=live rewound_to=0 cursor_next_block=1 resumed\n"; output.String() != want {
			t.Fatalf("rewind zero output = %q, want %q", output.String(), want)
		}
	})

	t.Run("finalized or provider failure changes nothing", func(t *testing.T) {
		f := newOperatorFixture(t)
		f.seedPosition("finality_violation", false)
		before := operatorDigest(t, f.pool)
		err := f.app(&bytes.Buffer{}).execute(context.Background(), []string{
			"chain", "resume", "--config", f.path, "--chain", "local-a", "--rewind-to", "5",
		})
		if err == nil || !strings.Contains(err.Error(), "must be below the recorded finalized block; nothing was changed") {
			t.Fatalf("rewind finalized error = %v", err)
		}
		if after := operatorDigest(t, f.pool); after != before {
			t.Fatal("rewind finalized changed stored state")
		}

		f.server.FaultUntilCleared("eth_getBlockByNumber",
			rpcserver.HTTPStatus(http.StatusServiceUnavailable, "", "unavailable"))
		err = f.app(&bytes.Buffer{}).execute(context.Background(), []string{
			"chain", "resume", "--config", f.path, "--chain", "local-a", "--rewind-to", "3",
		})
		if err == nil || !strings.Contains(err.Error(), "nothing was changed") {
			t.Fatalf("provider-failed rewind error = %v", err)
		}
		if after := operatorDigest(t, f.pool); after != before {
			t.Fatal("provider-failed rewind changed stored state")
		}
	})

	t.Run("stored rewind boundary must match provider", func(t *testing.T) {
		f := newOperatorFixture(t)
		f.seedPosition("finality_violation", false)
		f.chain.ReorgFinalized(2, nil, nil)
		served, ok := f.chain.HeaderAt(4)
		if !ok {
			t.Fatal("replacement block 4 is missing")
		}
		before := operatorDigest(t, f.pool)
		err := f.app(&bytes.Buffer{}).execute(context.Background(), []string{
			"chain", "resume", "--config", f.path, "--chain", "local-a", "--rewind-to", "4",
		})
		want := fmt.Sprintf(
			"chain local-a live stream resume refused: ingest.resume: invalid_request: stored block 4 has hash %s but provider serves %s; run chain inspect; nothing was changed",
			f.headers[4].Hash.Hex(), served.Hash.Hex(),
		)
		if err == nil || err.Error() != want {
			t.Fatalf("unsafe rewind error = %v, want %q", err, want)
		}
		if after := operatorDigest(t, f.pool); after != before {
			t.Fatalf("unsafe rewind changed state\nbefore: %s\nafter:  %s", before, after)
		}

		var output bytes.Buffer
		if err := f.app(&output).execute(context.Background(), []string{
			"chain", "resume", "--config", f.path, "--chain", "local-a", "--rewind-to", "3",
		}); err != nil {
			t.Fatal(err)
		}
		if want := "chain=local-a stream=live rewound_to=3 cursor_next_block=4 resumed\n"; output.String() != want {
			t.Fatalf("safe rewind output = %q, want %q", output.String(), want)
		}
	})
}

func TestChainResumeRewindPinsNamedProvider(t *testing.T) {
	var firstCalls atomic.Int32
	first := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		firstCalls.Add(1)
		http.Error(response, "wrong provider", http.StatusServiceUnavailable)
	}))
	t.Cleanup(first.Close)
	f := newOperatorFixture(t)
	f.path = writeOperatorConfig(t, []operatorProvider{
		{name: "first", url: first.URL},
		{name: "second", url: f.server.URL()},
	})
	configured, err := config.Load(f.path, f.env)
	if err != nil {
		t.Fatal(err)
	}
	f.configured = configured
	f.seedPosition("finality_violation", false)
	var output bytes.Buffer
	if err := f.app(&output).execute(context.Background(), []string{
		"chain", "resume", "--config", f.path, "--chain", "local-a",
		"--provider", "second", "--rewind-to", "3",
	}); err != nil {
		t.Fatal(err)
	}
	if want := "chain=local-a stream=live rewound_to=3 cursor_next_block=4 resumed\n"; output.String() != want {
		t.Fatalf("named-provider rewind output = %q, want %q", output.String(), want)
	}
	if firstCalls.Load() != 0 {
		t.Fatalf("unselected provider received %d requests", firstCalls.Load())
	}
	if len(f.upstream.Calls()) == 0 {
		t.Fatal("selected provider received no request")
	}
}

func TestChainResumeRewindPrintsLiveStreamFirstBlock(t *testing.T) {
	f := newOperatorFixture(t)
	f.seedPosition("finality_violation", false)
	if _, err := f.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET from_block = 3, from_block_time = $2
WHERE chain_id = $1 AND stream = 'live'`, operatorChainID, f.headers[3].Time); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := f.app(&output).execute(context.Background(), []string{
		"chain", "resume", "--config", f.path, "--chain", "local-a", "--rewind-to", "1",
	}); err != nil {
		t.Fatal(err)
	}
	if want := "chain=local-a stream=live rewound_to=1 cursor_next_block=3 resumed\n"; output.String() != want {
		t.Fatalf("below-start rewind output = %q, want %q", output.String(), want)
	}
}

func TestChainResumeUnknownCommitOutcome(t *testing.T) {
	f := newOperatorFixture(t)
	f.seedPosition("finality_violation", false)
	proxy := faultproxy.New(t, f.databaseURL)
	databaseURL, err := url.Parse(f.databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	databaseURL.Host = proxy.Addr()
	f.env = valuesEnv(map[string]string{"OPERATOR_DATABASE_URL": databaseURL.String()})

	var output bytes.Buffer
	app := f.app(&output)
	app.resumeChain = resumeWithHeldCommit(proxy)
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go func() {
		result <- app.execute(ctx, []string{
			"chain", "resume", "--config", f.path, "--chain", "local-a", "--rewind-to", "3",
		})
	}()
	if err := proxy.AwaitParked(ctx, 1); err != nil {
		t.Fatal(err)
	}
	proxy.Down(faultproxy.ResetConnections())
	var commandErr error
	select {
	case commandErr = <-result:
	case <-ctx.Done():
		t.Fatal("resume command did not return after its commit response was cut")
	}
	wantPrefix := "chain local-a live stream resume failed: "
	wantSuffix := "; outcome is not known; the change is made in one transaction and was therefore made in full or not at all; check the chain's status before running the command again"
	if commandErr == nil || !strings.HasPrefix(commandErr.Error(), wantPrefix) ||
		!strings.HasSuffix(commandErr.Error(), wantSuffix) {
		t.Fatalf("unknown commit error = %v, want prefix %q and suffix %q", commandErr, wantPrefix, wantSuffix)
	}
	if output.Len() != 0 {
		t.Fatalf("unknown commit stdout = %q, want empty", output.String())
	}
	var status string
	var next uint64
	var finalized *uint64
	if err := f.pool.QueryRow(context.Background(), `SELECT c.status, c.next_block, s.finalized_number
FROM ingest_cursors c JOIN chain_state s USING (chain_id)
WHERE c.chain_id = $1 AND c.stream = 'live'`, operatorChainID).Scan(&status, &next, &finalized); err != nil {
		t.Fatal(err)
	}
	if status != "active" || next != 4 || finalized != nil {
		t.Fatalf("committed rewind status/next/finalized = %s/%d/%v, want active/4/nil", status, next, finalized)
	}
}

func TestChainResumeFailureWording(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		unknown bool
		want    string
	}{
		{
			name: "known refusal",
			err:  core.Errorf(core.KindInvalidRequest, "ingest.resume", "live stream is not halted"),
			want: "chain local-a live stream resume refused: ingest.resume: invalid_request: live stream is not halted; nothing was changed",
		},
		{
			name:    "unknown transaction outcome",
			err:     core.Errorf(core.KindTransient, "database.commit", "connection closed"),
			unknown: true,
			want:    "chain local-a live stream resume failed: database.commit: transient: connection closed; outcome is not known; the change is made in one transaction and was therefore made in full or not at all; check the chain's status before running the command again",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := resumeCommandError("local-a", test.err, test.unknown).Error(); got != test.want {
				t.Fatalf("resume failure wording = %q, want %q", got, test.want)
			}
		})
	}
}

func TestChainRewindBlockIsDecimal(t *testing.T) {
	f := newOperatorFixture(t)
	f.seedPosition("finality_violation", false)
	err := f.app(&bytes.Buffer{}).execute(context.Background(), []string{
		"chain", "resume", "--config", f.path, "--chain", "local-a", "--rewind-to", "010",
	})
	if err == nil || !strings.Contains(err.Error(), "rewind block 10 must be below the recorded finalized block") {
		t.Fatalf("leading-zero rewind error = %v, want decimal block 10", err)
	}
}

func TestChainCommandUsageErrors(t *testing.T) {
	t.Parallel()
	app := application{stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: closedEnv}
	tests := [][]string{
		{"chain", "inspect"},
		{"chain", "inspect", "--config", "x"},
		{"chain", "inspect", "--chain", "x"},
		{"chain", "inspect", "--config", "x", "--chain", "x", "--rewind-to", "0"},
		{"chain", "resume", "--config", "x", "--chain", "x", "--rewind-to", "not-a-block"},
		{"chain", "resume", "--config", "x", "--chain", "x", "--rewind-to", "0x2"},
		{"chain", "resume", "--config", "x", "--chain", "x", "--rewind-to", "0b11"},
		{"chain", "resume", "--config", "x", "--chain", "x", "--rewind-to", "1_000"},
		{"chain", "resume", "--config", "x", "--chain", "x", "--rewind-to", "-1"},
		{"chain", "resume", "--config", "x", "--chain", "x", "--rewind-to", ""},
		{"chain", "inspect", "--config", "x", "--chain", "x", "--provider", ""},
		{"chain", "resume", "--config", "x", "--chain", "x", "--provider", ""},
		{"chain", "resume", "--config", "x", "--chain", "x", "stray"},
	}
	for _, args := range tests {
		err := app.execute(context.Background(), args)
		var usage *usageError
		if !errors.As(err, &usage) || usage.usage != chainUsage {
			t.Errorf("execute(%q) error = %v, want chain usage error", args, err)
		}
	}
	if !strings.Contains(globalUsage, "--provider NAME") || !strings.Contains(globalUsage, "--rewind-to BLOCK") {
		t.Fatalf("global usage does not name chain options:\n%s", globalUsage)
	}
}

func operatorDigest(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var digest string
	err := pool.QueryRow(context.Background(), `SELECT jsonb_build_object(
'chain_state', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.chain_id), '[]') FROM chain_state v),
'cursors', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.chain_id, v.stream), '[]') FROM ingest_cursors v),
'raw_logs', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.chain_id, v.block_number, v.log_index), '[]') FROM raw_logs v),
'blocks', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.chain_id, v.number), '[]') FROM blocks v),
'leases', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.name), '[]') FROM leases v),
'incidents', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.id), '[]') FROM incidents v),
'outbox', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.id), '[]') FROM outbox v),
'sends', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.chain_id, v.block_number), '[]') FROM message_sends v),
'messages', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.message_id), '[]') FROM messages v)
)::text`).Scan(&digest)
	if err != nil {
		t.Fatal(err)
	}
	return digest
}
