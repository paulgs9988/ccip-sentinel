package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

type namedChainClient struct {
	core.ChainClient
	name string
}

func (c *namedChainClient) ProviderName() string { return c.name }

type missingHeadersClient struct{ core.ChainClient }

func (c *missingHeadersClient) HeadersByNumbers(
	ctx context.Context,
	numbers []uint64,
) ([]core.Header, error) {
	headers, err := c.ChainClient.HeadersByNumbers(ctx, numbers)
	if err != nil {
		return nil, err
	}
	if len(headers) > 0 {
		headers[0] = core.Header{}
	}
	return headers, nil
}

type boundedInspectClient struct {
	core.ChainClient
	top      uint64
	stored   core.Hash
	changed  core.Hash
	calls    atomic.Int32
	maxBatch atomic.Int32
}

func (c *boundedInspectClient) HeadersByNumbers(
	_ context.Context,
	numbers []uint64,
) ([]core.Header, error) {
	c.calls.Add(1)
	for {
		old := c.maxBatch.Load()
		if int32(len(numbers)) <= old || c.maxBatch.CompareAndSwap(old, int32(len(numbers))) { // #nosec G115 -- bounded test batch.
			break
		}
	}
	headers := make([]core.Header, len(numbers))
	for index, number := range numbers {
		hash := c.stored
		if number == c.top {
			hash = c.changed
		}
		headers[index] = core.Header{Number: number, Hash: hash}
	}
	return headers, nil
}

type reversibleSink struct{}

func (reversibleSink) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	for _, block := range change.Reverted {
		if _, err := tx.Exec(ctx, `DELETE FROM ingest_test_net WHERE block_hash = $1`, block.Hash.Bytes()); err != nil {
			return err
		}
	}
	if change.Batch == nil {
		return nil
	}
	for _, log := range change.Batch.Logs {
		if _, err := tx.Exec(ctx, `INSERT INTO ingest_test_net (block_hash, log_index)
VALUES ($1, $2) ON CONFLICT DO NOTHING`, log.BlockHash.Bytes(), log.LogIndex); err != nil {
			return err
		}
	}
	return nil
}

type gatedRevokeLeaseManager struct {
	core.LeaseManager
	called      chan struct{}
	proceed     chan struct{}
	releaseOnce sync.Once
}

func (l *gatedRevokeLeaseManager) Revoke(
	ctx context.Context,
	tx pgx.Tx,
	name string,
	at time.Time,
) error {
	close(l.called)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.proceed:
		return l.LeaseManager.Revoke(ctx, tx, name, at)
	}
}

func (l *gatedRevokeLeaseManager) release() {
	l.releaseOnce.Do(func() { close(l.proceed) })
}

type gatedLatestClient struct {
	core.ChainClient
	called      chan struct{}
	proceed     chan struct{}
	releaseOnce sync.Once
}

func (c *gatedLatestClient) HeaderByTag(ctx context.Context, tag core.BlockTag) (core.Header, error) {
	if tag != core.TagLatest {
		return c.ChainClient.HeaderByTag(ctx, tag)
	}
	close(c.called)
	select {
	case <-ctx.Done():
		return core.Header{}, ctx.Err()
	case <-c.proceed:
		return c.ChainClient.HeaderByTag(ctx, tag)
	}
}

func (c *gatedLatestClient) release() {
	c.releaseOnce.Do(func() { close(c.proceed) })
}

func prepareOperatorChain(t *testing.T) *engineHarness {
	t.Helper()
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 5, 0xB0)
	h.chain.SetFinalized(5)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "operator-prepare")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	awaitLiveNext(t, h, 6)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	return h
}

func operatorStateDigest(t *testing.T, h *engineHarness) string {
	t.Helper()
	var digest string
	err := h.pool.QueryRow(context.Background(), `SELECT jsonb_build_object(
'chain_state', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.chain_id), '[]'::jsonb) FROM chain_state v),
'cursors', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.chain_id, v.stream), '[]'::jsonb) FROM ingest_cursors v),
'raw_logs', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.chain_id, v.block_number, v.log_index, v.block_hash), '[]'::jsonb) FROM raw_logs v),
'blocks', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.chain_id, v.number, v.hash), '[]'::jsonb) FROM blocks v),
'reorgs', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.id), '[]'::jsonb) FROM reorgs v),
'reconciliation', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.id), '[]'::jsonb) FROM reconciliation_runs v),
'leases', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.name), '[]'::jsonb) FROM leases v),
'incidents', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.id), '[]'::jsonb) FROM incidents v),
'outbox', (SELECT COALESCE(jsonb_agg(to_jsonb(v) ORDER BY v.id), '[]'::jsonb) FROM outbox v)
)::text`).Scan(&digest)
	if err != nil {
		t.Fatal(err)
	}
	return digest
}

func haltOperatorStream(t *testing.T, h *engineHarness, stream, haltKind string) {
	t.Helper()
	incidentKind := core.IncidentChainHalted
	incidentKey := testChainID.String()
	severity := core.SeverityCritical
	if haltKind == "finality_violation" {
		incidentKind = core.IncidentReorgBeyondFinality
	} else if stream != "live" {
		incidentKey = backfillIncidentKey(testChainID, stream)
		severity = core.SeverityWarning
	}
	err := store.InTx(context.Background(), h.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(context.Background(), `UPDATE ingest_cursors
SET status = 'halted', halt_kind = $3, status_reason = 'operator test halt', updated_at = $4
WHERE chain_id = $1 AND stream = $2`, testChainID, stream, haltKind, h.clock.Now()); err != nil {
			return err
		}
		if stream == "live" {
			if err := h.window.SetStatus(
				context.Background(), tx, testChainID, core.ChainHalted, "operator test halt", h.clock.Now(),
			); err != nil {
				return err
			}
		}
		_, _, err := h.incident.Open(context.Background(), tx, core.Incident{
			Kind:       incidentKind,
			Key:        incidentKey,
			Severity:   severity,
			Title:      "Operator test halt",
			Summary:    "Operator test halt",
			Provenance: core.Observed,
			DataSource: core.DataLive,
			ChainID:    testChainID,
			At:         h.clock.Now(),
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func resumeChainForTest(
	t *testing.T,
	h *engineHarness,
	rewindTo *uint64,
	client core.ChainClient,
	sink core.LogSink,
) error {
	t.Helper()
	return ResumeChain(
		context.Background(), h.pool, testChainID, rewindTo,
		h.leases, h.window, h.incident, sink, client, h.clock, h.registry,
	)
}

func operatorBoundaryLog(t *testing.T, h *engineHarness, block uint64, logIndex uint32) core.Log {
	t.Helper()
	logs := h.chain.CanonicalLogs(testFilter, block, block)
	if len(logs) != 1 {
		t.Fatalf("canonical logs at block %d = %d, want 1", block, len(logs))
	}
	log := logs[0]
	log.LogIndex = logIndex
	return log
}

func writeOperatorBoundaryLog(
	t *testing.T,
	h *engineHarness,
	lease core.Lease,
	log core.Log,
) {
	t.Helper()
	writer := &Engine{chain: testChainID}
	err := store.InTx(context.Background(), h.pool, func(tx pgx.Tx) error {
		if err := h.leases.CheckFence(context.Background(), tx, lease); err != nil {
			return err
		}
		return writer.insertRawLogsFrom(
			context.Background(), tx, []core.Log{log}, core.SourceBackfill, h.clock.Now(), false,
		)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestT8InspectFindsAgreementWithoutChangingState(t *testing.T) {
	h := prepareOperatorChain(t)
	before := operatorStateDigest(t, h)
	h.chain.ReorgFinalized(2,
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xC1}}},
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xC2}}},
	)
	named := &namedChainClient{ChainClient: h.upstream, name: "operator-provider"}
	result, err := InspectChain(context.Background(), h.pool, testChainID, named, 2)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != InspectDetermined || result.Agreement == nil || result.Agreement.Number != 3 ||
		result.FirstMismatch == nil || result.FirstMismatch.Number != 4 || result.Provider != "operator-provider" {
		t.Fatalf("inspection result = %+v, want agreement 3 and first mismatch 4", result)
	}
	for _, call := range h.upstream.Calls() {
		if call.Method == testkit.MethodHeadersByNumbers && len(call.Numbers) > 2 {
			t.Fatalf("inspection header batch = %d, want at most 2", len(call.Numbers))
		}
	}

	h.upstream.Fail(
		testkit.MethodHeadersByNumbers,
		core.Errorf(core.KindTransient, "test.headers", "unavailable"),
		1,
	)
	failed, err := InspectChain(context.Background(), h.pool, testChainID, h.upstream, 2)
	if err != nil {
		t.Fatal(err)
	}
	if failed.State != InspectUndetermined || failed.Agreement != nil {
		t.Fatalf("failed-provider inspection = %+v, want undetermined", failed)
	}
	missing, err := InspectChain(
		context.Background(), h.pool, testChainID,
		&missingHeadersClient{ChainClient: h.upstream}, 2,
	)
	if err != nil {
		t.Fatal(err)
	}
	if missing.State != InspectUndetermined || missing.Agreement != nil {
		t.Fatalf("missing-header inspection = %+v, want undetermined", missing)
	}
	if after := operatorStateDigest(t, h); after != before {
		t.Fatalf("inspect changed stored state\nbefore: %s\nafter:  %s", before, after)
	}
}

func TestInspectChainStartsWithRecordedFinalizedBlock(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 1, 0xC4)
	if _, _ = h.chain.MineBlock(); h.chain.Head().Number != 2 {
		t.Fatal("empty finalized block was not mined")
	}
	h.chain.SetFinalized(2)
	engine := h.newEngine(t, databaseSink{}, nil)
	lease := h.acquire(t, "inspect-empty-finalized")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	awaitLiveNext(t, h, 3)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}

	h.chain.ReorgFinalized(1, nil)
	result, err := InspectChain(context.Background(), h.pool, testChainID, h.upstream, 2)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != InspectDetermined || result.RecordedFinalized == nil ||
		result.RecordedFinalized.Number != 2 || result.Agreement == nil || result.Agreement.Number != 1 ||
		result.FirstMismatch == nil || result.FirstMismatch.Number != 2 {
		t.Fatalf("empty-finalized-block inspection = %+v, want finalized/mismatch 2 and agreement 1", result)
	}
}

func TestInspectChainRefusesSelfContradictingFinalizedRecord(t *testing.T) {
	h := prepareOperatorChain(t)
	contradictory := bytes.Repeat([]byte{0x7C}, 32)
	if _, err := h.pool.Exec(context.Background(), `UPDATE raw_logs
SET block_hash = $2
WHERE chain_id = $1 AND block_number = 5 AND canonical`, testChainID, contradictory); err != nil {
		t.Fatal(err)
	}
	result, err := InspectChain(context.Background(), h.pool, testChainID, h.upstream, 2)
	if err != nil {
		t.Fatal(err)
	}
	storedHash, err := core.HashFromBytes(contradictory)
	if err != nil {
		t.Fatal(err)
	}
	wantReason := fmt.Sprintf(
		"stored canonical log block at finalized height 5 has hash %s, not recorded finalized hash %s",
		storedHash.Hex(), h.chain.Head().Hash.Hex(),
	)
	if result.State != InspectUndetermined || result.Agreement != nil || result.Reason != wantReason {
		t.Fatalf("self-contradicting inspection = %+v, want reason %q", result, wantReason)
	}
}

func TestInspectChainPagesStoredBlocksDownward(t *testing.T) {
	h := prepareOperatorChain(t)
	stored, err := core.HashFromBytes(bytes.Repeat([]byte{0xA5}, 32))
	if err != nil {
		t.Fatal(err)
	}
	changed, err := core.HashFromBytes(bytes.Repeat([]byte{0x5A}, 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(context.Background(), `INSERT INTO raw_logs (
chain_id, block_hash, log_index, block_number, block_time,
tx_hash, tx_index, address, topic0, topics, data, canonical, source, ingested_at
)
SELECT $1, $2, height::integer, height, $3,
       decode(repeat('11', 32), 'hex'), 0, decode(repeat('22', 20), 'hex'),
       NULL, ARRAY[]::bytea[], ''::bytea, TRUE, 'live', $3
FROM generate_series(6, 10005) AS height`, testChainID, stored.Bytes(), h.clock.Now()); err != nil {
		t.Fatal(err)
	}
	// A conflicting stored hash far below the first agreement must never be
	// reached by the downward walk.
	if _, err := h.pool.Exec(context.Background(), `INSERT INTO raw_logs (
chain_id, block_hash, log_index, block_number, block_time,
tx_hash, tx_index, address, topic0, topics, data, canonical, source, ingested_at
) VALUES ($1, $2, 20000, 6, $3, $2, 0, $4, NULL, ARRAY[]::bytea[], ''::bytea, TRUE, 'live', $3)`,
		testChainID, changed.Bytes(), h.clock.Now(), testAddress.Bytes()); err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(context.Background(), `UPDATE chain_state
SET finalized_number = 10005, finalized_hash = $2 WHERE chain_id = $1`,
		testChainID, stored.Bytes()); err != nil {
		t.Fatal(err)
	}
	client := &boundedInspectClient{
		ChainClient: h.upstream,
		top:         10005,
		stored:      stored,
		changed:     changed,
	}
	result, err := InspectChain(context.Background(), h.pool, testChainID, client, 64)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != InspectDetermined || result.Agreement == nil || result.Agreement.Number != 10004 ||
		result.FirstMismatch == nil || result.FirstMismatch.Number != 10005 {
		t.Fatalf("paged inspection result = %+v", result)
	}
	if client.calls.Load() > 2 || client.maxBatch.Load() > 64 {
		t.Fatalf("paged inspection header calls/max batch = %d/%d, want at most 2/64",
			client.calls.Load(), client.maxBatch.Load())
	}
}

type leaseSnapshot struct {
	holder string
	token  int64
	expiry time.Time
}

func readLeaseSnapshot(t *testing.T, h *engineHarness) leaseSnapshot {
	t.Helper()
	var snapshot leaseSnapshot
	if err := h.pool.QueryRow(context.Background(), `SELECT holder, fencing_token, expires_at
FROM leases WHERE name = $1`, "ingest/"+testChainID.String()).Scan(
		&snapshot.holder, &snapshot.token, &snapshot.expiry,
	); err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestT9ResumeWithoutRewindRevokesOnlyForHaltedStream(t *testing.T) {
	h := prepareOperatorChain(t)
	lease := h.acquire(t, "t9-old-run")
	beforeLease := readLeaseSnapshot(t, h)
	err := resumeChainForTest(t, h, nil, nil, databaseSink{})
	if core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("resume active stream = %v, want invalid request", err)
	}
	if afterLease := readLeaseSnapshot(t, h); afterLease != beforeLease {
		t.Fatalf("refused resume changed lease from %+v to %+v", beforeLease, afterLease)
	}

	mineLogs(h.chain, 1, 0xC3)
	h.chain.SetFinalized(6)
	gated := &rangeGateClient{
		ChainClient: h.upstream,
		through:     6,
		started:     make(chan core.BlockRange, 1),
		release:     make(chan struct{}),
	}
	oldEngine := h.newEngineUsing(t, databaseSink{}, &oneClientPinner{client: gated}, nil)
	oldCtx, oldCancel := context.WithCancel(context.Background())
	defer oldCancel()
	oldDone := make(chan error, 1)
	go func() { oldDone <- oldEngine.Run(oldCtx, lease, testFilter) }()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	select {
	case blockRange := <-gated.started:
		if blockRange.From != 6 {
			waitCancel()
			t.Fatalf("old run read = %s, want range beginning at 6", blockRange)
		}
	case <-waitCtx.Done():
		waitCancel()
		t.Fatal("old run did not start its next range")
	}
	waitCancel()
	haltOperatorStream(t, h, "live", "finality_violation")
	if err := resumeChainForTest(t, h, nil, nil, databaseSink{}); err != nil {
		t.Fatal(err)
	}
	close(gated.release)
	waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
	select {
	case err := <-oldDone:
		if !errors.Is(err, core.ErrFenced) {
			waitCancel()
			t.Fatalf("old run after resume = %v, want fenced", err)
		}
	case <-waitCtx.Done():
		waitCancel()
		t.Fatal("old run did not fail its next fence check")
	}
	waitCancel()

	var cursorStatus, incidentStatus string
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&cursorStatus); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM incidents
WHERE kind = $1 AND dedup_key = $2 ORDER BY id DESC LIMIT 1`,
		core.IncidentReorgBeyondFinality, testChainID.String()).Scan(&incidentStatus); err != nil {
		t.Fatal(err)
	}
	if cursorStatus != "active" || incidentStatus != "resolved" {
		t.Fatalf("resumed cursor/incident = %s/%s, want active/resolved", cursorStatus, incidentStatus)
	}

	lease = h.acquire(t, "t9-new-run")
	newEngine := h.newEngine(t, databaseSink{}, nil)
	cancel, done := runToWait(t, newEngine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	awaitLiveNext(t, h, 7)
}

func TestResumeChainLeavesHaltedBackfillAndItsIncidentAlone(t *testing.T) {
	h := prepareOperatorChain(t)
	const stream = "backfill/resume/1-2"
	insertTestBackfill(t, h, stream, testFilter, 1, 2)
	haltOperatorStream(t, h, stream, "range_failed")
	haltOperatorStream(t, h, "live", "finality_violation")
	_ = h.acquire(t, "resume-live-and-backfill")
	if err := resumeChainForTest(t, h, nil, nil, databaseSink{}); err != nil {
		t.Fatal(err)
	}
	var liveStatus, backfillStatus, chainIncident, backfillIncident string
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&liveStatus); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM ingest_cursors
WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(&backfillStatus); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM incidents
WHERE kind = 'reorg_beyond_finality' AND dedup_key = $1`, testChainID.String()).Scan(&chainIncident); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM incidents
WHERE kind = 'chain_halted' AND dedup_key = $1`,
		backfillIncidentKey(testChainID, stream)).Scan(&backfillIncident); err != nil {
		t.Fatal(err)
	}
	if liveStatus != "active" || backfillStatus != "halted" ||
		chainIncident != "resolved" || backfillIncident != "open" {
		t.Fatalf("resume live/backfill/chain incident/backfill incident = %s/%s/%s/%s",
			liveStatus, backfillStatus, chainIncident, backfillIncident)
	}
}

func createOperatorNetTable(t *testing.T, h *engineHarness) {
	t.Helper()
	if _, err := h.pool.Exec(context.Background(), `CREATE TABLE ingest_test_net (
block_hash BYTEA NOT NULL, log_index INTEGER NOT NULL, PRIMARY KEY (block_hash, log_index)
)`); err != nil {
		t.Fatal(err)
	}
}

func markBackfillComplete(t *testing.T, h *engineHarness, stream string, next uint64) {
	t.Helper()
	if _, err := h.pool.Exec(context.Background(), `UPDATE ingest_cursors
SET next_block = $3, status = 'complete', updated_at = $4
WHERE chain_id = $1 AND stream = $2`, testChainID, stream, next, h.clock.Now()); err != nil {
		t.Fatal(err)
	}
}

func assertStoredCanonicalLogs(t *testing.T, h *engineHarness, want []core.Log) {
	t.Helper()
	type identity struct {
		block core.Hash
		index uint32
		data  string
	}
	rows, err := h.pool.Query(context.Background(), `SELECT block_hash, log_index, data
FROM raw_logs WHERE chain_id = $1 AND canonical ORDER BY block_number, log_index`, testChainID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := make([]identity, 0, len(want))
	for rows.Next() {
		var hashBytes, data []byte
		var index uint32
		if err := rows.Scan(&hashBytes, &index, &data); err != nil {
			t.Fatal(err)
		}
		hash, err := core.HashFromBytes(hashBytes)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, identity{block: hash, index: index, data: string(data)})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	expected := make([]identity, 0, len(want))
	for _, log := range want {
		expected = append(expected, identity{block: log.BlockHash, index: log.LogIndex, data: string(log.Data)})
	}
	if !slices.Equal(got, expected) {
		t.Fatalf("stored canonical logs = %v, want %v", got, expected)
	}
}

func TestT10ResumeWithRewindRestoresCanonicalState(t *testing.T) {
	h := newEngineHarness(t)
	createOperatorNetTable(t, h)
	h.useTagFinality(t)
	mineLogs(h.chain, 5, 0xD0)
	h.chain.SetFinalized(5)
	engine := h.newEngine(t, reversibleSink{}, nil)
	lease := h.acquire(t, "t10-prepare")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	awaitLiveNext(t, h, 6)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(context.Background(), `UPDATE chain_state
SET verified_number = 5 WHERE chain_id = $1`, testChainID); err != nil {
		t.Fatal(err)
	}
	haltOperatorStream(t, h, "live", "finality_violation")

	tooHigh := uint64(5)
	lease = h.acquire(t, "t10-refused")
	beforeLease := readLeaseSnapshot(t, h)
	err := resumeChainForTest(t, h, &tooHigh, h.upstream, reversibleSink{})
	if core.KindOf(err) != core.KindInvalidRequest {
		t.Fatalf("rewind to finalized block = %v, want invalid request", err)
	}
	if afterLease := readLeaseSnapshot(t, h); afterLease != beforeLease {
		t.Fatalf("refused rewind changed lease from %+v to %+v", beforeLease, afterLease)
	}
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}

	insertTestBackfill(t, h, "backfill/t10/above", testFilter, 4, 5)
	markBackfillComplete(t, h, "backfill/t10/above", 6)
	insertTestBackfill(t, h, "backfill/t10/across", testFilter, 2, 4)
	markBackfillComplete(t, h, "backfill/t10/across", 5)
	insertTestBackfill(t, h, "backfill/t10/below", testFilter, 1, 2)
	markBackfillComplete(t, h, "backfill/t10/below", 3)

	oldBlock4 := h.chain.CanonicalLogs(testFilter, 4, 4)[0].BlockHash
	h.chain.ReorgFinalized(2,
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xE4}}},
		[]testkit.LogSpec{{Address: testAddress, Topics: []core.Hash{testTopic}, Data: []byte{0xE5}}},
	)
	unsafe := uint64(4)
	beforeUnsafe := operatorStateDigest(t, h)
	err = resumeChainForTest(t, h, &unsafe, h.upstream, reversibleSink{})
	wantUnsafe := fmt.Sprintf(
		"ingest.resume: invalid_request: stored block 4 has hash %s but provider serves %s; run chain inspect",
		oldBlock4.Hex(), h.chain.CanonicalLogs(testFilter, 4, 4)[0].BlockHash.Hex(),
	)
	if core.KindOf(err) != core.KindInvalidRequest || err.Error() != wantUnsafe {
		t.Fatalf("unsafe rewind = %v, want %q", err, wantUnsafe)
	}
	if afterUnsafe := operatorStateDigest(t, h); afterUnsafe != beforeUnsafe {
		t.Fatalf("unsafe rewind changed state\nbefore: %s\nafter:  %s", beforeUnsafe, afterUnsafe)
	}
	rewindTo := uint64(3)
	if err := resumeChainForTest(t, h, &rewindTo, h.upstream, reversibleSink{}); err != nil {
		t.Fatal(err)
	}
	err = resumeChainForTest(t, h, &rewindTo, h.upstream, reversibleSink{})
	if core.KindOf(err) != core.KindInvalidRequest ||
		err.Error() != "ingest.resume: invalid_request: live stream is not halted" {
		t.Fatalf("second rewind = %v, want live stream refusal", err)
	}

	var next uint64
	var safe, finalized, verified *uint64
	if err := h.pool.QueryRow(context.Background(), `SELECT c.next_block,
s.safe_number, s.finalized_number, s.verified_number
FROM ingest_cursors c JOIN chain_state s USING (chain_id)
WHERE c.chain_id = $1 AND c.stream = 'live'`, testChainID).Scan(
		&next, &safe, &finalized, &verified,
	); err != nil {
		t.Fatal(err)
	}
	if next != 4 || safe != nil || finalized != nil || verified == nil || *verified != 3 {
		t.Fatalf("rewound position next/safe/finalized/verified = %d/%v/%v/%v", next, safe, finalized, verified)
	}
	var canonical, net, orphanedFinal, reorgs int
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND canonical`, testChainID).Scan(&canonical); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_net`).Scan(&net); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM raw_logs
WHERE chain_id = $1 AND NOT canonical AND block_number IN (4, 5)`, testChainID).Scan(&orphanedFinal); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM reorgs
WHERE chain_id = $1 AND ancestor_number = 3`, testChainID).Scan(&reorgs); err != nil {
		t.Fatal(err)
	}
	if canonical != 3 || net != 3 || orphanedFinal != 2 || reorgs != 1 {
		t.Fatalf("after rewind canonical/net/orphaned-final/reorgs = %d/%d/%d/%d, want 3/3/2/1",
			canonical, net, orphanedFinal, reorgs)
	}

	rows, err := h.pool.Query(context.Background(), `SELECT stream, next_block, status
FROM ingest_cursors WHERE chain_id = $1 AND kind = 'backfill' ORDER BY stream`, testChainID)
	if err != nil {
		t.Fatal(err)
	}
	gotBackfills := make([]string, 0, 3)
	for rows.Next() {
		var stream, status string
		var streamNext uint64
		if err := rows.Scan(&stream, &streamNext, &status); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		gotBackfills = append(gotBackfills, fmt.Sprintf("%s:%d:%s", stream, streamNext, status))
	}
	rows.Close()
	wantBackfills := []string{
		"backfill/t10/above:4:active",
		"backfill/t10/across:4:active",
		"backfill/t10/below:3:complete",
	}
	if !slices.Equal(gotBackfills, wantBackfills) {
		t.Fatalf("backfills after rewind = %v, want %v", gotBackfills, wantBackfills)
	}

	lease = h.acquire(t, "t10-next-run")
	engine = h.newEngine(t, reversibleSink{}, func(config *Config) {
		config.BackfillWorkers = 2
	})
	cancel, done = runToWait(t, engine, h.clock, lease, testFilter)
	defer stopRun(t, cancel, done)
	awaitLiveNext(t, h, 6)
	for attempt := 0; attempt < 20; attempt++ {
		var unfinished int
		if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND status <> 'complete'`, testChainID).Scan(&unfinished); err != nil {
			t.Fatal(err)
		}
		if unfinished == 0 {
			break
		}
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := h.clock.AwaitWaiters(waitCtx, 1); err != nil {
			waitCancel()
			t.Fatal(err)
		}
		waitCancel()
		h.clock.Advance(time.Second)
	}
	awaitBackfillsComplete(t, h)
	want := h.chain.CanonicalLogs(testFilter, 1, h.chain.Head().Number)
	assertStoredCanonicalLogs(t, h, want)
	if err := h.pool.QueryRow(context.Background(), `SELECT count(*) FROM ingest_test_net`).Scan(&net); err != nil {
		t.Fatal(err)
	}
	if net != len(want) {
		t.Fatalf("final sink rows = %d, want %d canonical logs", net, len(want))
	}
}

func TestResumeChainRechecksStoredBoundaryAfterRevocation(t *testing.T) {
	tests := []struct {
		name       string
		prepareLog func(*testing.T, *engineHarness) core.Log
		wantRefuse bool
	}{
		{
			name: "conflicting hash at boundary",
			prepareLog: func(t *testing.T, h *engineHarness) core.Log {
				log := operatorBoundaryLog(t, h, 3, 103)
				hash, err := core.HashFromBytes(bytes.Repeat([]byte{0xE3}, 32))
				if err != nil {
					t.Fatal(err)
				}
				log.BlockHash = hash
				return log
			},
			wantRefuse: true,
		},
		{
			name: "new higher boundary",
			prepareLog: func(t *testing.T, h *engineHarness) core.Log {
				log := operatorBoundaryLog(t, h, 3, 103)
				if _, err := h.pool.Exec(context.Background(), `DELETE FROM raw_logs
WHERE chain_id = $1 AND canonical AND block_number = 3`, testChainID); err != nil {
					t.Fatal(err)
				}
				return log
			},
			wantRefuse: true,
		},
		{
			name: "new log above boundary",
			prepareLog: func(t *testing.T, h *engineHarness) core.Log {
				return operatorBoundaryLog(t, h, 4, 104)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := prepareOperatorChain(t)
			log := test.prepareLog(t, h)
			const backfill = "backfill/operator-boundary/1-5"
			insertTestBackfill(t, h, backfill, testFilter, 1, 5)
			haltOperatorStream(t, h, "live", "finality_violation")
			lease := h.acquire(t, "operator-boundary-writer")
			gated := &gatedLatestClient{
				ChainClient: h.upstream,
				called:      make(chan struct{}),
				proceed:     make(chan struct{}),
			}
			t.Cleanup(gated.release)
			rewindTo := uint64(3)
			done := make(chan error, 1)
			go func() {
				done <- ResumeChain(
					context.Background(), h.pool, testChainID, &rewindTo,
					h.leases, h.window, h.incident, databaseSink{}, gated, h.clock, h.registry,
				)
			}()

			waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
			select {
			case <-gated.called:
			case <-waitCtx.Done():
				waitCancel()
				t.Fatal("resume did not finish its stored-boundary comparison")
			}
			waitCancel()
			writeOperatorBoundaryLog(t, h, lease, log)
			beforeResume := operatorStateDigest(t, h)
			gated.release()

			waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
			var err error
			select {
			case err = <-done:
			case <-waitCtx.Done():
				waitCancel()
				t.Fatal("resume did not finish after the provider continued")
			}
			waitCancel()
			if test.wantRefuse {
				const want = "ingest.resume: invalid_request: stored record changed while the command ran; " +
					"run chain inspect again"
				if core.KindOf(err) != core.KindInvalidRequest || err.Error() != want {
					t.Fatalf("resume after stored boundary changed = %v, want %q", err, want)
				}
				if afterResume := operatorStateDigest(t, h); afterResume != beforeResume {
					t.Fatalf("refused resume changed state\nbefore: %s\nafter:  %s", beforeResume, afterResume)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var canonical bool
			var orphanedAt *time.Time
			if err := h.pool.QueryRow(context.Background(), `SELECT canonical, orphaned_at
FROM raw_logs WHERE chain_id = $1 AND block_hash = $2 AND log_index = $3`,
				testChainID, log.BlockHash.Bytes(), log.LogIndex).Scan(&canonical, &orphanedAt); err != nil {
				t.Fatal(err)
			}
			if canonical || orphanedAt == nil {
				t.Fatalf("new log above rewind canonical/orphaned_at = %t/%v, want false/non-nil", canonical, orphanedAt)
			}
		})
	}
}

func TestResumeChainReadsStoredBoundaryAfterLeaseRevocation(t *testing.T) {
	h := prepareOperatorChain(t)
	log := operatorBoundaryLog(t, h, 3, 103)
	hash, err := core.HashFromBytes(bytes.Repeat([]byte{0xE3}, 32))
	if err != nil {
		t.Fatal(err)
	}
	log.BlockHash = hash
	const backfill = "backfill/operator-revocation/1-5"
	insertTestBackfill(t, h, backfill, testFilter, 1, 5)
	haltOperatorStream(t, h, "live", "finality_violation")
	lease := h.acquire(t, "operator-revocation-writer")
	gated := &gatedRevokeLeaseManager{
		LeaseManager: h.leases,
		called:       make(chan struct{}),
		proceed:      make(chan struct{}),
	}
	t.Cleanup(gated.release)
	rewindTo := uint64(3)
	done := make(chan error, 1)
	go func() {
		done <- ResumeChain(
			context.Background(), h.pool, testChainID, &rewindTo,
			gated, h.window, h.incident, databaseSink{}, h.upstream, h.clock, h.registry,
		)
	}()

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	select {
	case <-gated.called:
	case <-waitCtx.Done():
		waitCancel()
		t.Fatal("resume did not reach lease revocation")
	}
	waitCancel()
	writeOperatorBoundaryLog(t, h, lease, log)
	beforeResume := operatorStateDigest(t, h)
	gated.release()

	waitCtx, waitCancel = context.WithTimeout(context.Background(), 10*time.Second)
	select {
	case err = <-done:
	case <-waitCtx.Done():
		waitCancel()
		t.Fatal("resume did not finish after lease revocation")
	}
	waitCancel()
	const want = "ingest.resume: invalid_request: stored record changed while the command ran; " +
		"run chain inspect again"
	if core.KindOf(err) != core.KindInvalidRequest || err.Error() != want {
		t.Fatalf("resume after stored boundary changed = %v, want %q", err, want)
	}
	if afterResume := operatorStateDigest(t, h); afterResume != beforeResume {
		t.Fatalf("refused resume changed state\nbefore: %s\nafter:  %s", beforeResume, afterResume)
	}
}

func TestResumeWithNoStoredLogAtOrBelowBoundary(t *testing.T) {
	h := prepareOperatorChain(t)
	haltOperatorStream(t, h, "live", "finality_violation")
	rewindTo := uint64(0)
	if err := resumeChainForTest(t, h, &rewindTo, h.upstream, databaseSink{}); err != nil {
		t.Fatal(err)
	}
	var next uint64
	if err := h.pool.QueryRow(context.Background(), `SELECT next_block FROM ingest_cursors
WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(&next); err != nil {
		t.Fatal(err)
	}
	if next != 1 {
		t.Fatalf("rewind with no stored log at or below boundary next block = %d, want 1", next)
	}
}

func TestResumeBelowLiveFirstBlockPreservesStartAndResetsHistory(t *testing.T) {
	h := newEngineHarness(t)
	h.useTagFinality(t)
	mineLogs(h.chain, 5, 0xD4)
	h.chain.SetFinalized(5)
	engine := h.newEngine(t, databaseSink{}, func(config *Config) {
		config.Start = BlockStart(3)
	})
	lease := h.acquire(t, "resume-below-start-prepare")
	cancel, done := runToWait(t, engine, h.clock, lease, testFilter)
	awaitLiveNext(t, h, 6)
	stopRun(t, cancel, done)
	if err := h.leases.Release(context.Background(), lease); err != nil {
		t.Fatal(err)
	}
	const stream = "backfill/rewind-below-start/0-4"
	insertTestBackfill(t, h, stream, testFilter, 0, 4)
	markBackfillComplete(t, h, stream, 5)
	haltOperatorStream(t, h, stream, "range_failed")
	haltOperatorStream(t, h, "live", "finality_violation")
	rewindTo := uint64(1)
	if err := resumeChainForTest(t, h, &rewindTo, h.upstream, databaseSink{}); err != nil {
		t.Fatal(err)
	}
	wantFirst, err := h.upstream.HeaderByNumber(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	wantHead := h.chain.Head()
	var from, next, backfillNext uint64
	var fromTime, createdHeadTime time.Time
	var backfillStatus, backfillIncident string
	if err := h.pool.QueryRow(context.Background(), `SELECT from_block, from_block_time, next_block
FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live'`, testChainID).Scan(
		&from, &fromTime, &next,
	); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT next_block, status, created_head_time
FROM ingest_cursors WHERE chain_id = $1 AND stream = $2`, testChainID, stream).Scan(
		&backfillNext, &backfillStatus, &createdHeadTime,
	); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.QueryRow(context.Background(), `SELECT status FROM incidents
WHERE kind = 'chain_halted' AND dedup_key = $1`,
		backfillIncidentKey(testChainID, stream)).Scan(&backfillIncident); err != nil {
		t.Fatal(err)
	}
	if from != 3 || next != 3 || !fromTime.Equal(wantFirst.Time) || backfillNext != 2 ||
		backfillStatus != "active" || !createdHeadTime.Equal(wantHead.Time) || backfillIncident != "resolved" {
		t.Fatalf("below-start rewind live %d/%d/%s backfill %d/%s/%s incident %s",
			from, next, fromTime, backfillNext, backfillStatus, createdHeadTime, backfillIncident)
	}
}
