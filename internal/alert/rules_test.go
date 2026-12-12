package alert

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

var ruleTestTime = time.Date(2025, 1, 10, 12, 0, 0, 0, time.UTC)

const (
	testSource core.ChainSelector = 100
	testDest   core.ChainSelector = 200
)

type ruleFixture struct {
	pool *pgxpool.Pool
	cfg  Config
	seen time.Time
	at   time.Time
}

func newRuleFixture(t *testing.T) ruleFixture {
	t.Helper()
	pool := testkit.NewDB(t)
	testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 1, Selector: testSource, Name: "source"})
	testkit.SeedChain(t, pool, testkit.ChainSeed{
		ChainID: 2, Selector: testDest, Name: "dest", FinalityMode: core.FinalityByTag,
	})
	seen := ruleTestTime
	at := seen.Add(time.Minute)
	headHash, finalHash := testHash(1), testHash(2)
	mustExec(t, pool, `
INSERT INTO chain_state (
 chain_id, status, head_number, head_hash, head_time, head_observed_at,
 finalized_number, finalized_hash, finalized_time, finalized_observed_at, updated_at
) VALUES (2, 'live', 1000, $1, $2, $3, 900, $4, $5, $3, $3)`,
		headHash.Bytes(), seen, at, finalHash.Bytes(), seen.Add(-20*time.Minute))
	offramp, router := testAddress(1), testAddress(2)
	filter := fmt.Sprintf(`{"addresses":[%q],"topic0":[]}`, offramp.Hex())
	mustExec(t, pool, `
INSERT INTO ingest_cursors (
 chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
 next_block, status, created_at, updated_at
) VALUES (2, 'live', 'live', $1, $2::jsonb, 1, $3, 1001, 'active', $4, $4)`,
		testHash(3).Bytes(), filter, seen.Add(-10*time.Hour), at)
	mustExec(t, pool, `
INSERT INTO contracts (
 chain_id, address, role, supported, ramps_read_block_number,
 ramps_read_block_time, ramps_read_at, origin, first_seen_at, last_seen_at
) VALUES (2, $1, 'router', true, 1000, $2, $3, 'configured', $3, $3)`,
		router.Bytes(), seen, at)
	mustExec(t, pool, `INSERT INTO lanes (source_selector, dest_selector, created_at)
VALUES ($1::numeric, $2::numeric, $3)`, testSource.String(), testDest.String(), at)
	cfg := (Config{Chains: []ChainConfig{
		{ChainID: 1, Selector: testSource, FinalityMode: core.FinalityByDepth,
			ExpectedFinality: time.Minute, HeadStallAfter: 2 * time.Minute},
		{ChainID: 2, Selector: testDest, FinalityMode: core.FinalityByTag,
			ExpectedFinality: 10 * time.Minute, HeadStallAfter: 2 * time.Minute},
	}}).WithDefaults()
	cfg.DelayedAfter = time.Hour
	cfg.StalledAfter = 2 * time.Hour
	cfg.DelayedLookback = 7 * 24 * time.Hour
	cfg.FailedAfter = 10 * time.Minute
	cfg.FailedLookback = 24 * time.Hour
	cfg.CommitExecutionBudget = time.Hour
	cfg.CommitLookback = 7 * 24 * time.Hour
	return ruleFixture{pool: pool, cfg: cfg, seen: seen, at: at}
}

func TestMessagesDelayedBoundariesAndVisibility(t *testing.T) {
	tests := []struct {
		name      string
		readyHead time.Time
		readyAt   time.Time
		mutate    func(*testing.T, ruleFixture)
		wantState ResultState
		wantSev   core.Severity
	}{
		{name: "threshold exactly", readyHead: ruleTestTime.Add(-time.Hour), readyAt: ruleTestTime.Add(time.Minute - time.Hour), wantState: ResultFinding, wantSev: core.SeverityWarning},
		{name: "chain clock misses by one second", readyHead: ruleTestTime.Add(-time.Hour + time.Second), readyAt: ruleTestTime.Add(time.Minute - time.Hour), wantState: ResultClear},
		{name: "service clock misses by one second", readyHead: ruleTestTime.Add(-time.Hour), readyAt: ruleTestTime.Add(time.Minute - time.Hour + time.Second), wantState: ResultClear},
		{name: "stalled exactly", readyHead: ruleTestTime.Add(-2 * time.Hour), readyAt: ruleTestTime.Add(time.Minute - 2*time.Hour), wantState: ResultFinding, wantSev: core.SeverityCritical},
		{name: "incomplete", readyHead: ruleTestTime.Add(-time.Hour), readyAt: ruleTestTime.Add(time.Minute - time.Hour), mutate: addExecutionDecodeFailure, wantState: ResultUnknown},
		{name: "catching up without coverage time", readyHead: ruleTestTime.Add(-time.Hour), readyAt: ruleTestTime.Add(time.Minute - time.Hour), mutate: addUnknownBackfill, wantState: ResultUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuleFixture(t)
			if tt.mutate != nil {
				tt.mutate(t, f)
			}
			insertMessage(t, f.pool, messageSeed{
				id: 1, version: core.Version20, state: core.StateSourceFinalized,
				sentAt: f.seen.Add(-3 * time.Hour), readyHead: tt.readyHead, readyAt: tt.readyAt,
			})
			results := evaluateRule(t, f.pool, &delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at)
			result := resultFor(t, results, laneKey(testSource, testDest))
			if result.State != tt.wantState {
				t.Fatalf("state = %s, want %s", result.State, tt.wantState)
			}
			if tt.wantSev != "" && result.Incident.Severity != tt.wantSev {
				t.Fatalf("severity = %s, want %s", result.Incident.Severity, tt.wantSev)
			}
		})
	}
}

func TestExecutionsFailedBoundariesAndVersions(t *testing.T) {
	tests := []struct {
		name      string
		version   core.MessageVersion
		send      bool
		execAt    time.Time
		wantState ResultState
	}{
		{name: "threshold exactly", version: core.Version20, send: true, execAt: ruleTestTime.Add(-10 * time.Minute), wantState: ResultFinding},
		{name: "threshold missed by second", version: core.Version20, send: true, execAt: ruleTestTime.Add(-10*time.Minute + time.Second), wantState: ResultClear},
		{name: "two point zero without send", version: core.Version20, execAt: ruleTestTime.Add(-20 * time.Minute), wantState: ResultClear},
		{name: "one point six without send", version: core.Version16, execAt: ruleTestTime.Add(-20 * time.Minute), wantState: ResultFinding},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuleFixture(t)
			var sentAt time.Time
			if tt.send {
				sentAt = f.seen.Add(-time.Hour)
			}
			insertMessage(t, f.pool, messageSeed{
				id: 2, version: tt.version, state: core.StateFailed,
				send: tt.send, sentAt: sentAt, execAt: tt.execAt,
			})
			results := evaluateRule(t, f.pool, &failedRule{ruleBase{cfg: f.cfg, kind: core.IncidentExecutionsFailed}}, f.at)
			if got := resultFor(t, results, laneKey(testSource, testDest)).State; got != tt.wantState {
				t.Fatalf("state = %s, want %s", got, tt.wantState)
			}
		})
	}
}

func TestCommitUnexecutedMissingAndAttemptMatching(t *testing.T) {
	tests := []struct {
		name       string
		rootTime   time.Time
		executions []executionSeed
		wantState  ResultState
	}{
		{name: "missing sequence", rootTime: ruleTestTime.Add(-2 * time.Hour), executions: []executionSeed{{sequence: 10}}, wantState: ResultFinding},
		{name: "failed attempt counts", rootTime: ruleTestTime.Add(-2 * time.Hour), executions: []executionSeed{{sequence: 10}, {sequence: 11}}, wantState: ResultClear},
		{name: "other offramp does not count", rootTime: ruleTestTime.Add(-2 * time.Hour), executions: []executionSeed{{sequence: 10}, {sequence: 11, otherOfframp: true}}, wantState: ResultFinding},
		{name: "inside execution budget ignored", rootTime: ruleTestTime.Add(-time.Hour + time.Second), wantState: ResultClear},
		{name: "outside lookback ignored", rootTime: ruleTestTime.Add(-7*24*time.Hour - time.Second), wantState: ResultClear},
		{name: "before coverage ignored", rootTime: ruleTestTime.Add(-11 * time.Hour), wantState: ResultClear},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuleFixture(t)
			insertRoot(t, f.pool, 1, tt.rootTime, 10, 11)
			for i, execution := range tt.executions {
				insertExecution(t, f.pool, uint64(i+1), execution)
			}
			results := evaluateRule(t, f.pool, &commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}, f.at)
			result := resultFor(t, results, laneKey(testSource, testDest))
			if result.State != tt.wantState {
				t.Fatalf("state = %s, want %s", result.State, tt.wantState)
			}
			if tt.name == "missing sequence" && !evidenceHas(result.Incident.Evidence, "firstMissingSequence", "11") {
				t.Fatalf("missing sequence evidence: %+v", result.Incident.Evidence)
			}
		})
	}
}

func TestChainRuleBoundaries(t *testing.T) {
	t.Run("finality", func(t *testing.T) {
		tests := []struct {
			name      string
			lag       time.Duration
			mode      core.FinalityMode
			missing   bool
			wantState ResultState
		}{
			{name: "threshold exactly", lag: 30 * time.Minute, mode: core.FinalityByTag, wantState: ResultClear},
			{name: "exceeds by one second", lag: 30*time.Minute + time.Second, mode: core.FinalityByTag, wantState: ResultFinding},
			{name: "depth policy", lag: time.Hour, mode: core.FinalityByDepth, wantState: ResultClear},
			{name: "position missing", mode: core.FinalityByTag, missing: true, wantState: ResultUnknown},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				f := newRuleFixture(t)
				f.cfg.Chains[1].FinalityMode = tt.mode
				f.cfg.Chains[1].FinalityStallAfter = 30 * time.Minute
				if tt.missing {
					mustExec(t, f.pool, `UPDATE chain_state SET finalized_time = NULL WHERE chain_id = 2`)
				} else {
					mustExec(t, f.pool, `UPDATE chain_state SET finalized_time = $1 WHERE chain_id = 2`, f.seen.Add(-tt.lag))
				}
				results := evaluateRule(t, f.pool, &finalityRule{ruleBase{cfg: f.cfg, kind: core.IncidentFinalityStalled}}, f.at)
				if got := resultFor(t, results, "2").State; got != tt.wantState {
					t.Fatalf("state = %s, want %s", got, tt.wantState)
				}
			})
		}
	})

	t.Run("head", func(t *testing.T) {
		tests := []struct {
			name      string
			age       time.Duration
			status    core.ChainStatus
			threshold time.Duration
			wantState ResultState
		}{
			{name: "threshold exactly", age: 2 * time.Minute, status: core.ChainLive, threshold: 2 * time.Minute, wantState: ResultClear},
			{name: "exceeds by one second", age: 2*time.Minute + time.Second, status: core.ChainLive, threshold: 2 * time.Minute, wantState: ResultFinding},
			{name: "degraded", age: time.Hour, status: core.ChainDegraded, threshold: 2 * time.Minute, wantState: ResultUnknown},
			{name: "unknown", age: time.Hour, status: core.ChainUnknown, threshold: 2 * time.Minute, wantState: ResultUnknown},
			{name: "syncing", age: time.Hour, status: core.ChainSyncing, threshold: 2 * time.Minute, wantState: ResultUnknown},
			{name: "halted", age: time.Hour, status: core.ChainHalted, threshold: 2 * time.Minute, wantState: ResultUnknown},
			{name: "switched off", age: time.Hour, status: core.ChainLive, threshold: 0, wantState: ResultClear},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				f := newRuleFixture(t)
				f.cfg.Chains[1].HeadStallAfter = tt.threshold
				mustExec(t, f.pool, `UPDATE chain_state SET status = $1, head_time = $2 WHERE chain_id = 2`, tt.status, f.at.Add(-tt.age))
				results := evaluateRule(t, f.pool, &headRule{ruleBase{cfg: f.cfg, kind: core.IncidentHeadStalled}}, f.at)
				if got := resultFor(t, results, "2").State; got != tt.wantState {
					t.Fatalf("state = %s, want %s", got, tt.wantState)
				}
			})
		}
	})
}

func TestLaneStatusRules(t *testing.T) {
	tests := []struct {
		name      string
		mutate    func(*testing.T, ruleFixture)
		kind      core.IncidentKind
		wantKey   string
		wantState ResultState
	}{
		{name: "cursed", mutate: func(t *testing.T, f ruleFixture) { setLaneStatus(t, f, true, true, false) }, kind: core.IncidentLaneCursed, wantKey: laneKey(testSource, testDest), wantState: ResultFinding},
		{name: "not cursed", mutate: func(t *testing.T, f ruleFixture) { setLaneStatus(t, f, true, false, false) }, kind: core.IncidentLaneCursed, wantKey: laneKey(testSource, testDest), wantState: ResultClear},
		{name: "curse unknown", mutate: func(t *testing.T, f ruleFixture) { setLaneStatus(t, f, true, nil, false) }, kind: core.IncidentLaneCursed, wantKey: laneKey(testSource, testDest), wantState: ResultUnknown},
		{name: "global curse", mutate: func(t *testing.T, f ruleFixture) { setLaneStatus(t, f, true, false, true) }, kind: core.IncidentLaneCursed, wantKey: "chain:" + testSource.String(), wantState: ResultFinding},
		{name: "disabled", mutate: func(t *testing.T, f ruleFixture) { setLaneStatus(t, f, false, false, false) }, kind: core.IncidentLaneDisabled, wantKey: laneKey(testSource, testDest), wantState: ResultFinding},
		{name: "enabled", mutate: func(t *testing.T, f ruleFixture) { setLaneStatus(t, f, true, false, false) }, kind: core.IncidentLaneDisabled, wantKey: laneKey(testSource, testDest), wantState: ResultClear},
		{name: "status-only lane", mutate: func(t *testing.T, f ruleFixture) {
			setLaneStatus(t, f, true, true, false)
			mustExec(t, f.pool, `DELETE FROM lanes`)
		}, kind: core.IncidentLaneCursed, wantKey: laneKey(testSource, testDest), wantState: ResultFinding},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuleFixture(t)
			tt.mutate(t, f)
			rule := &laneStatusRule{ruleBase: ruleBase{cfg: f.cfg, kind: tt.kind}, cursed: tt.kind == core.IncidentLaneCursed}
			result := resultFor(t, evaluateRule(t, f.pool, rule, f.at), tt.wantKey)
			if result.State != tt.wantState {
				t.Fatalf("state = %s, want %s", result.State, tt.wantState)
			}
		})
	}
}

func TestMessageRuleExpiredClearedAndUnknown(t *testing.T) {
	tests := []struct {
		name      string
		prepare   func(*testing.T, ruleFixture)
		wantState ResultState
		expired   bool
	}{
		{name: "expired", prepare: func(t *testing.T, f ruleFixture) {
			insertMessage(t, f.pool, messageSeed{id: 20, version: core.Version20, state: core.StateSourceFinalized,
				sentAt: f.seen.Add(-5 * time.Hour), readyHead: f.seen.Add(-4 * time.Hour), readyAt: f.at.Add(-4 * time.Hour)})
		}, wantState: ResultClear, expired: true},
		{name: "cleared", wantState: ResultClear},
		{name: "unknown", prepare: addExecutionDecodeFailure, wantState: ResultUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuleFixture(t)
			f.cfg.DelayedLookback = 3 * time.Hour
			insertOpenIncident(t, f.pool, core.IncidentMessagesDelayed, laneKey(testSource, testDest))
			if tt.prepare != nil {
				tt.prepare(t, f)
			}
			result := resultFor(t, evaluateRule(t, f.pool,
				&delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at),
				laneKey(testSource, testDest))
			if result.State != tt.wantState || result.Expired != tt.expired {
				t.Fatalf("result = %+v, want state %s expired %t", result, tt.wantState, tt.expired)
			}
		})
	}
}

func TestScanLimitAndEvidence(t *testing.T) {
	t.Run("finding is lower bound and evidence is bounded oldest first", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.ScanLimit = 2
		f.cfg.EvidenceLimit = 1
		for id, age := range []time.Duration{3 * time.Hour, 2 * time.Hour, 90 * time.Minute} {
			insertMessage(t, f.pool, messageSeed{
				id: uint64(30 + id), version: core.Version20, state: core.StateSourceFinalized,
				sentAt: f.seen.Add(-4 * time.Hour), readyHead: f.seen.Add(-age), readyAt: f.at.Add(-age),
			})
		}
		result := resultFor(t, evaluateRule(t, f.pool,
			&delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at),
			laneKey(testSource, testDest))
		if result.State != ResultFinding || !evidenceHas(result.Incident.Evidence, "count", "at least 2") {
			t.Fatalf("unexpected result: %+v", result)
		}
		var ids []string
		for _, evidence := range result.Incident.Evidence {
			if evidence.Label == "messageId" {
				ids = append(ids, evidence.Value)
			}
		}
		if len(ids) != 1 || ids[0] != testHash(30).Hex() {
			t.Fatalf("message evidence = %v, want oldest only", ids)
		}
		if result.Incident.DataSource != core.DataSimulated {
			t.Fatalf("data source = %s, want simulated", result.Incident.DataSource)
		}
	})

	t.Run("no finding at root scan limit is unknown", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.ScanLimit = 1
		insertRoot(t, f.pool, 1, f.seen.Add(-3*time.Hour), 10, 10)
		insertExecution(t, f.pool, 1, executionSeed{sequence: 10})
		insertRoot(t, f.pool, 2, f.seen.Add(-2*time.Hour), 11, 11)
		result := resultFor(t, evaluateRule(t, f.pool,
			&commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}, f.at),
			laneKey(testSource, testDest))
		if result.State != ResultUnknown {
			t.Fatalf("state = %s, want unknown", result.State)
		}
	})
}

func TestDelayedCandidatesMatchAssessMessage(t *testing.T) {
	f := newRuleFixture(t)
	f.cfg.ScanLimit = 1000
	f.cfg.EvidenceLimit = 1000
	rng := rand.New(rand.NewPCG(41, 97)) // #nosec G404 -- deterministic property data in a test.
	type expectedMessage struct {
		id        core.Hash
		readyHead time.Time
	}
	var expected []expectedMessage
	view := core.DestinationView{
		Indexed: true, Status: core.ChainLive, SeenUntil: f.seen, SeenAt: f.at,
		LiveFrom: f.seen.Add(-10 * time.Hour), CoverageFrom: f.seen.Add(-10 * time.Hour),
	}
	thresholds := f.cfg.thresholds(testSource, testDest)
	for i := range 200 {
		headAge := time.Duration(rng.IntN(int((8*24*time.Hour)/time.Second))) * time.Second
		observedAge := time.Duration(rng.IntN(10_801)) * time.Second
		state := core.StateSourceFinalized
		if i%2 == 1 {
			state = core.StateFailed
		}
		version := core.Version20
		if i%3 == 1 {
			version = core.Version16
		}
		sentAt := f.seen.Add(-time.Duration(rng.IntN(12*60*60)) * time.Second)
		switch i {
		case 0:
			sentAt = view.CoverageFrom
			headAge = 2 * time.Hour
			observedAge = 2 * time.Hour
		case 1:
			sentAt = view.CoverageFrom.Add(-time.Second)
		case 2:
			headAge = f.cfg.DelayedLookback
			observedAge = 2 * time.Hour
		case 3:
			headAge = f.cfg.DelayedLookback + time.Second
		}
		seed := messageSeed{
			id: uint64(1000 + i), version: version, state: state,
			sentAt: sentAt, readyHead: f.seen.Add(-headAge), readyAt: f.at.Add(-observedAge), execAt: f.seen.Add(-time.Minute),
		}
		insertMessage(t, f.pool, seed)
		assessment := core.AssessMessage(core.AssessInput{
			Version: seed.version, State: seed.state, SendObserved: true, SentAt: seed.sentAt,
			Ready: true, ReadyHeadTime: seed.readyHead, ReadyObservedAt: seed.readyAt,
			Destination: view, Thresholds: thresholds,
		})
		insideLookback := !seed.readyHead.Before(f.seen.Add(-f.cfg.DelayedLookback))
		insideCoverage := !seed.sentAt.Before(view.CoverageFrom)
		if insideLookback && insideCoverage && assessment.Has(core.FlagDelayed) {
			expected = append(expected, expectedMessage{id: testHash(seed.id), readyHead: seed.readyHead})
		}
	}
	slices.SortFunc(expected, func(a, b expectedMessage) int {
		if order := a.readyHead.Compare(b.readyHead); order != 0 {
			return order
		}
		return slices.Compare(a.id[:], b.id[:])
	})
	result := resultFor(t, evaluateRule(t, f.pool,
		&delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at),
		laneKey(testSource, testDest))
	var actual []core.Hash
	for _, evidence := range result.Incident.Evidence {
		if evidence.Label != "messageId" {
			continue
		}
		id, err := core.ParseHash(evidence.Value)
		if err != nil {
			t.Fatal(err)
		}
		actual = append(actual, id)
	}
	want := make([]core.Hash, len(expected))
	for i := range expected {
		want[i] = expected[i].id
	}
	if !slices.Equal(actual, want) {
		t.Fatalf("candidate mismatch: got %d ids, want %d", len(actual), len(want))
	}
}

type messageSeed struct {
	id        uint64
	version   core.MessageVersion
	state     core.MessageState
	send      bool
	sentAt    time.Time
	readyHead time.Time
	readyAt   time.Time
	execAt    time.Time
}

func insertMessage(t *testing.T, pool *pgxpool.Pool, seed messageSeed) {
	t.Helper()
	if seed.state == core.StateSourceFinalized || !seed.sentAt.IsZero() {
		seed.send = true
	}
	var sendID any
	var sendHash any
	var sentAt any
	if seed.send {
		sendID, sendHash, sentAt = 1, testHash(seed.id+100).Bytes(), seed.sentAt
	}
	ready := !seed.readyHead.IsZero()
	var readyHead, readyAt any
	if ready {
		readyHead, readyAt = seed.readyHead, seed.readyAt
	}
	var execID, execHash, execAt, execSuccess any
	if seed.state == core.StateFailed {
		execID, execHash, execAt, execSuccess = 2, testHash(seed.id+200).Bytes(), seed.execAt, false
	}
	ordering := seed.sentAt
	if ordering.IsZero() {
		ordering = seed.execAt
	}
	mustExec(t, pool, `
INSERT INTO messages (
 message_id, state, version, source_selector, dest_selector, sequence_number,
 send_chain_id, send_block_hash, sent_at, source_ready, source_ready_head_time,
 source_ready_observed_at, source_ready_witnessed,
 exec_chain_id, exec_block_hash, exec_time, exec_success,
 ordering_time, created_at, updated_at
) VALUES ($1, $2, $3, $4::numeric, $5::numeric, $6,
 $7, $8, $9, $10, $11, $12, $10,
 $13, $14, $15, $16, $17, $18, $18)`,
		testHash(seed.id).Bytes(), seed.state, seed.version, testSource.String(), testDest.String(), seed.id,
		sendID, sendHash, sentAt, ready, readyHead, readyAt,
		execID, execHash, execAt, execSuccess, ordering, ruleTestTime)
}

type executionSeed struct {
	sequence     uint64
	otherOfframp bool
}

func insertExecution(t *testing.T, pool *pgxpool.Pool, id uint64, seed executionSeed) {
	t.Helper()
	offramp := testAddress(1)
	if seed.otherOfframp {
		offramp = testAddress(9)
	}
	mustExec(t, pool, `
INSERT INTO message_executions (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, offramp,
 version, message_id, source_selector, dest_selector, sequence_number,
 success, return_data, canonical, final, observed_at, observed_source
) VALUES (2, $1, $2, 800, $3, $4, $5, '1.6', $6, $7::numeric, $8::numeric,
 $9, false, ''::bytea, true, true, $3, 'live')`,
		testHash(300+id).Bytes(), id, ruleTestTime.Add(-90*time.Minute),
		testHash(400+id).Bytes(), offramp.Bytes(), testHash(500+id).Bytes(),
		testSource.String(), testDest.String(), seed.sequence)
}

func insertRoot(t *testing.T, pool *pgxpool.Pool, id uint64, at time.Time, minSeq, maxSeq uint64) {
	t.Helper()
	mustExec(t, pool, `
INSERT INTO commit_roots (
 chain_id, block_hash, log_index, root_index, block_number, block_time, tx_hash,
 offramp, dest_selector, source_selector, onramp, min_seq_nr, max_seq_nr,
 merkle_root, blessed, canonical, final, observed_at, observed_source
) VALUES (2, $1, $2, 0, 700, $3, $4, $5, $6::numeric, $7::numeric,
 $8, $9, $10, $11, true, true, true, $3, 'live')`,
		testHash(600+id).Bytes(), id, at, testHash(700+id).Bytes(), testAddress(1).Bytes(),
		testDest.String(), testSource.String(), testAddress(3).Bytes(), minSeq, maxSeq, testHash(800+id).Bytes())
}

func addExecutionDecodeFailure(t *testing.T, f ruleFixture) {
	t.Helper()
	mustExec(t, f.pool, `
INSERT INTO raw_logs (
 chain_id, block_hash, log_index, block_number, block_time, tx_hash, tx_index,
 address, topic0, topics, data, canonical, source, ingested_at
) VALUES (2, $1, 0, 999, $2, $3, 0, $4, $5, ARRAY[$5::bytea], ''::bytea, true, 'live', $6)`,
		testHash(900).Bytes(), f.seen, testHash(901).Bytes(), testAddress(1).Bytes(), executionTopic20.Bytes(), f.at)
	mustExec(t, f.pool, `
INSERT INTO decode_failures (
 chain_id, block_hash, log_index, block_number, address, topic0, reason, detail,
 decoder_version, first_failed_at, last_failed_at
) VALUES (2, $1, 0, 999, $2, $3, 'layout', 'bad', 1, $4, $4)`,
		testHash(900).Bytes(), testAddress(1).Bytes(), executionTopic20.Bytes(), f.at)
}

func addUnknownBackfill(t *testing.T, f ruleFixture) {
	t.Helper()
	mustExec(t, f.pool, `
INSERT INTO ingest_cursors (
 chain_id, stream, kind, filter_hash, filter, from_block, to_block, next_block,
 status, created_at, updated_at
) VALUES (2, 'backfill/x', 'backfill', $1, '{}'::jsonb, 1, 100, 1,
 'active', $2, $2)`, testHash(902).Bytes(), f.at)
}

func setLaneStatus(
	t *testing.T,
	f ruleFixture,
	sourceEnabled bool,
	sourceCursed any,
	sourceGlobal bool,
) {
	t.Helper()
	sourceOnramp, destOfframp := testAddress(4), testAddress(1)
	mustExec(t, f.pool, `
INSERT INTO contracts (
 chain_id, address, role, family, supported, origin, first_seen_at, last_seen_at
) VALUES
 (1, $1, 'onramp', '2.0', true, 'configured', $3, $3),
 (2, $2, 'offramp', '2.0', true, 'configured', $3, $3)`,
		sourceOnramp.Bytes(), destOfframp.Bytes(), f.at)
	mustExec(t, f.pool, `
INSERT INTO lane_contracts (
 chain_id, role, remote_selector, address, active, confirmed, watched,
 enabled, fee_quoter_enabled, cursed, globally_cursed, router_cursed,
 status_block_number, status_checked_at, first_seen_at, last_seen_at
) VALUES
 (1, 'onramp', $1::numeric, $2, true, true, true,
  $3, true, $4, $5, false, 100, $7, $7, $7),
	 (2, 'offramp', $6::numeric, $8, true, true, true,
	  true, NULL, false, false, false, 100, $7, $7, $7)`,
		testDest.String(), sourceOnramp.Bytes(), sourceEnabled, sourceCursed, sourceGlobal,
		testSource.String(), f.at, destOfframp.Bytes())
}

func insertOpenIncident(t *testing.T, pool *pgxpool.Pool, kind core.IncidentKind, key string) {
	t.Helper()
	mustExec(t, pool, `
INSERT INTO incidents (
 kind, dedup_key, severity, status, title, summary, provenance, data_source,
 lane_id, evidence, opened_at, updated_at
) VALUES ($1, $2, 'warning', 'open', 'test', 'test', 'inferred', 'simulated',
 $2, '[]'::jsonb, $3, $3)`, kind, key, ruleTestTime.Add(-time.Hour))
}

func evaluateRule(t *testing.T, pool *pgxpool.Pool, rule Rule, at time.Time) []Result {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	results, err := rule.Evaluate(t.Context(), tx, at)
	if err != nil {
		t.Fatalf("evaluate %s: %v", rule.Kind(), err)
	}
	return results
}

func resultFor(t *testing.T, results []Result, key string) Result {
	t.Helper()
	for _, result := range results {
		if result.Key == key {
			return result
		}
	}
	t.Fatalf("no result for %q in %+v", key, results)
	return Result{}
}

func evidenceHas(evidence []core.Evidence, label, value string) bool {
	for _, item := range evidence {
		if item.Label == label && item.Value == value {
			return true
		}
	}
	return false
}

func mustExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), query, args...); err != nil {
		t.Fatalf("exec SQL: %v\n%s", err, query)
	}
}

func testHash(value uint64) core.Hash {
	var hash core.Hash
	binary.BigEndian.PutUint64(hash[24:], value)
	return hash
}

func testAddress(value byte) core.Address {
	var address core.Address
	address[19] = value
	return address
}
