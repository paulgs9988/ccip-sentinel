package alert

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

type commitExpiryProbeTx struct {
	pgx.Tx
	evidence       []byte
	roots          []commitCandidate
	missingPayload []byte
}

func (tx *commitExpiryProbeTx) QueryRow(context.Context, string, ...any) pgx.Row {
	return commitExpiryEvidenceRow{evidence: tx.evidence}
}

func (tx *commitExpiryProbeTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	switch sql {
	case commitExpiredRootsQuery:
		return &commitExpiryRows{roots: tx.roots, index: -1}, nil
	case missingSequencesQuery:
		tx.missingPayload = append([]byte(nil), args[0].([]byte)...)
		return &commitExpiryRows{index: -1}, nil
	default:
		panic("unexpected commit expiry query")
	}
}

type commitExpiryEvidenceRow struct{ evidence []byte }

func (row commitExpiryEvidenceRow) Scan(dest ...any) error {
	*dest[0].(*[]byte) = append([]byte(nil), row.evidence...)
	return nil
}

type commitExpiryRows struct {
	pgx.Rows
	roots []commitCandidate
	index int
}

func (*commitExpiryRows) Close()     {}
func (*commitExpiryRows) Err() error { return nil }

func (rows *commitExpiryRows) Next() bool {
	rows.index++
	return rows.index < len(rows.roots)
}

func (rows *commitExpiryRows) Scan(dest ...any) error {
	root := rows.roots[rows.index]
	*dest[0].(*core.ChainID) = root.chainID
	*dest[1].(*[]byte) = root.blockHash.Bytes()
	*dest[2].(*int) = root.logIndex
	*dest[3].(*int) = root.rootIndex
	*dest[4].(*time.Time) = root.blockTime
	*dest[5].(*[]byte) = append([]byte(nil), root.offramp...)
	*dest[6].(*int64) = int64(root.minSequence) // #nosec G115 -- test values fit in int64.
	*dest[7].(*int64) = int64(root.maxSequence) // #nosec G115 -- test values fit in int64.
	*dest[8].(*[]byte) = root.merkleRoot.Bytes()
	return nil
}

func TestScenarioOnRampToUnindexedDest(t *testing.T) {
	f := newRuleFixture(t)
	mustExec(t, f.pool, `
INSERT INTO contracts (chain_id, address, role, family, supported, origin, first_seen_at, last_seen_at)
VALUES (1, $1, 'onramp', '2.0', true, 'configured', $2, $2)`, testAddress(40).Bytes(), f.at)
	mustExec(t, f.pool, `
INSERT INTO lane_contracts (
 chain_id, role, remote_selector, address, active, confirmed, watched,
 enabled, fee_quoter_enabled, cursed, globally_cursed, router_cursed,
 status_block_number, status_checked_at, first_seen_at, last_seen_at
) VALUES (1, 'onramp', 999, $1, true, true, true, false, true, true, false, false, 1, $2, $2, $2)`,
		testAddress(40).Bytes(), f.at)
	for _, tc := range []struct {
		kind   core.IncidentKind
		cursed bool
	}{
		{core.IncidentLaneCursed, true},
		{core.IncidentLaneDisabled, false},
	} {
		rule := &laneStatusRule{ruleBase: ruleBase{cfg: f.cfg, kind: tc.kind}, cursed: tc.cursed}
		got := resultFor(t, evaluateRule(t, f.pool, rule, f.at), "100-999")
		if got.State != ResultFinding || got.Incident.ChainID != 1 || got.Incident.DataSource != core.DataSimulated {
			t.Fatalf("%s result = %+v, want source-side finding", tc.kind, got)
		}
	}
}

func TestScenarioOffRampOnlyLane(t *testing.T) {
	f := newRuleFixture(t)
	mustExec(t, f.pool, `
INSERT INTO contracts (chain_id, address, role, family, supported, origin, first_seen_at, last_seen_at)
VALUES (2, $1, 'offramp', '2.0', true, 'configured', $2, $2)`, testAddress(41).Bytes(), f.at)
	mustExec(t, f.pool, `
INSERT INTO lane_contracts (
 chain_id, role, remote_selector, address, active, confirmed, watched,
 enabled, fee_quoter_enabled, cursed, globally_cursed, router_cursed,
 status_block_number, status_checked_at, first_seen_at, last_seen_at
) VALUES (2, 'offramp', 300, $1, true, true, true, false, NULL, true, false, false, 1, $2, $2, $2)`,
		testAddress(41).Bytes(), f.at)
	for _, kind := range []core.IncidentKind{core.IncidentLaneDisabled, core.IncidentLaneCursed} {
		rule := &laneStatusRule{ruleBase: ruleBase{cfg: f.cfg, kind: kind}, cursed: kind == core.IncidentLaneCursed}
		if got := resultFor(t, evaluateRule(t, f.pool, rule, f.at), "300-200").State; got != ResultFinding {
			t.Fatalf("initial %s state = %s", kind, got)
		}
	}
	mustExec(t, f.pool, `UPDATE lane_contracts SET enabled = true, cursed = false WHERE address = $1`, testAddress(41).Bytes())
	for _, kind := range []core.IncidentKind{core.IncidentLaneDisabled, core.IncidentLaneCursed} {
		rule := &laneStatusRule{ruleBase: ruleBase{cfg: f.cfg, kind: kind}, cursed: kind == core.IncidentLaneCursed}
		if got := resultFor(t, evaluateRule(t, f.pool, rule, f.at), "300-200").State; got != ResultClear {
			t.Fatalf("cleared %s state = %s", kind, got)
		}
	}
}

func TestScenarioUnconfirmedOffRamp(t *testing.T) {
	f := newRuleFixture(t)
	mustExec(t, f.pool, `
INSERT INTO contracts (chain_id, address, role, family, supported, origin, first_seen_at, last_seen_at)
VALUES (2, $1, 'offramp', '2.0', true, 'discovered', $2, $2)`, testAddress(42).Bytes(), f.at)
	mustExec(t, f.pool, `
INSERT INTO lane_contracts (chain_id, role, remote_selector, address, active, confirmed, named_block_number, named_block_hash, watched, first_seen_at, last_seen_at)
VALUES (2, 'offramp', $1::numeric, $2, true, false, 1000, $3, false, $4, $4)`,
		testSource.String(), testAddress(42).Bytes(), testHash(42).Bytes(), f.at)
	insertMessage(t, f.pool, messageSeed{id: 42, version: core.Version20, state: core.StateSourceFinalized,
		sentAt: f.seen.Add(-3 * time.Hour), readyHead: f.seen.Add(-2 * time.Hour), readyAt: f.at.Add(-2 * time.Hour)})
	got := resultFor(t, evaluateRule(t, f.pool,
		&delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at), laneKey(testSource, testDest))
	if got.State != ResultUnknown {
		t.Fatalf("state = %s, want unknown", got.State)
	}
}

func TestMessageVisibilityUnknownConditions(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*testing.T, ruleFixture)
	}{
		{"destination_not_live", func(t *testing.T, f ruleFixture) {
			mustExec(t, f.pool, `UPDATE chain_state SET status = 'syncing' WHERE chain_id = 2`)
		}},
		{"void_ramps_read_record", func(t *testing.T, f ruleFixture) {
			mustExec(t, f.pool, `UPDATE contracts SET ramps_read_block_number = NULL, ramps_read_block_time = NULL, ramps_read_at = NULL WHERE chain_id = 2 AND role = 'router'`)
		}},
		{"reorg_voided_ramps_read_record", func(t *testing.T, f ruleFixture) {
			mustExec(t, f.pool, `
INSERT INTO reorgs (
 chain_id, detected_at, ancestor_number, ancestor_hash, old_tip_number,
 old_tip_hash, new_head_number, new_head_hash, depth, blocks_orphaned,
 logs_orphaned, beyond_finality
) VALUES (2, $1, 999, $2, 1000, $3, 1001, $4, 1, 1, 0, false)`,
				f.at, testHash(44).Bytes(), testHash(45).Bytes(), testHash(46).Bytes())
		}},
		{"unreadable_offramp", func(t *testing.T, f ruleFixture) {
			mustExec(t, f.pool, `INSERT INTO contracts (chain_id,address,role,family,supported,unsupported_reason,origin,first_seen_at,last_seen_at)
VALUES (2,$1,'offramp','2.0',false,'unreadable','discovered',$2,$2)`, testAddress(43).Bytes(), f.at)
			mustExec(t, f.pool, `INSERT INTO lane_contracts (chain_id,role,remote_selector,address,active,confirmed,watched,first_seen_at,last_seen_at)
VALUES (2,'offramp',$1::numeric,$2,true,true,true,$3,$3)`, testSource.String(), testAddress(43).Bytes(), f.at)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuleFixture(t)
			tt.mutate(t, f)
			got := resultFor(t, evaluateRule(t, f.pool,
				&delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at), laneKey(testSource, testDest))
			if got.State != ResultUnknown {
				t.Fatalf("state = %s, want unknown", got.State)
			}
		})
	}
}

func TestCatchingUpKnownCoverageIsUnknown(t *testing.T) {
	f := newRuleFixture(t)
	mustExec(t, f.pool, `
INSERT INTO ingest_cursors (
 chain_id, stream, kind, filter_hash, filter, from_block, from_block_time,
 to_block, next_block, status, created_head_time, created_at, updated_at
) VALUES (2, 'backfill/known', 'backfill', $1, '{}'::jsonb, 100, $2, 500, 100,
 'active', $2, $3, $3)`, testHash(940).Bytes(), f.seen.Add(-9*time.Hour), f.at)
	got := resultFor(t, evaluateRule(t, f.pool,
		&delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at), laneKey(testSource, testDest))
	if got.State != ResultUnknown {
		t.Fatalf("state = %s, want unknown", got.State)
	}
}

func TestMessagesDelayedScanLimitWithoutFindingIsUnknown(t *testing.T) {
	for _, tc := range []struct {
		catching, limited bool
		want              ResultState
	}{{limited: true, want: ResultUnknown}, {catching: true, want: ResultUnknown}, {want: ResultClear}} {
		if got := emptyMessageResultState(tc.catching, tc.limited); got != tc.want {
			t.Fatalf("catching=%t limited=%t: state=%s want=%s", tc.catching, tc.limited, got, tc.want)
		}
	}
}

func TestFailedCoverageLookbackOrderLowerBoundAndExpiry(t *testing.T) {
	t.Run("coverage_strict_and_lookback_inclusive", func(t *testing.T) {
		f := newRuleFixture(t)
		coverage := f.seen.Add(-10 * time.Hour)
		insertMessage(t, f.pool, messageSeed{id: 60, version: core.Version16, state: core.StateFailed, execAt: coverage})
		insertMessage(t, f.pool, messageSeed{id: 61, version: core.Version16, state: core.StateFailed, execAt: coverage.Add(time.Second)})
		got := resultFor(t, evaluateRule(t, f.pool,
			&failedRule{ruleBase{cfg: f.cfg, kind: core.IncidentExecutionsFailed}}, f.at), laneKey(testSource, testDest))
		if got.State != ResultFinding || !evidenceHas(got.Incident.Evidence, "oldestMessage", testHash(61).Hex()) {
			t.Fatalf("result = %+v", got)
		}
	})
	t.Run("lookback_edge_inclusive", func(t *testing.T) {
		f := newRuleFixture(t)
		mustExec(t, f.pool, `UPDATE ingest_cursors SET from_block_time = $1 WHERE chain_id = 2 AND kind = 'live'`, f.seen.Add(-30*time.Hour))
		insertMessage(t, f.pool, messageSeed{id: 62, version: core.Version16, state: core.StateFailed, execAt: f.seen.Add(-f.cfg.FailedLookback)})
		insertMessage(t, f.pool, messageSeed{id: 63, version: core.Version16, state: core.StateFailed, execAt: f.seen.Add(-f.cfg.FailedLookback - time.Second)})
		got := resultFor(t, evaluateRule(t, f.pool,
			&failedRule{ruleBase{cfg: f.cfg, kind: core.IncidentExecutionsFailed}}, f.at), laneKey(testSource, testDest))
		if got.State != ResultFinding || !evidenceHas(got.Incident.Evidence, "count", "1") ||
			!evidenceHas(got.Incident.Evidence, "oldestMessage", testHash(62).Hex()) {
			t.Fatalf("result = %+v", got)
		}
	})
	t.Run("lower_bound_and_oldest_first", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.ScanLimit, f.cfg.EvidenceLimit = 2, 2
		for i, age := range []time.Duration{3 * time.Hour, 2 * time.Hour, time.Hour} {
			insertMessage(t, f.pool, messageSeed{id: uint64(70 + i), version: core.Version16, state: core.StateFailed, execAt: f.seen.Add(-age)})
		}
		got := resultFor(t, evaluateRule(t, f.pool,
			&failedRule{ruleBase{cfg: f.cfg, kind: core.IncidentExecutionsFailed}}, f.at), laneKey(testSource, testDest))
		if !evidenceHas(got.Incident.Evidence, "count", "at least 2") || !evidenceHas(got.Incident.Evidence, "oldestMessage", testHash(70).Hex()) {
			t.Fatalf("evidence = %+v", got.Incident.Evidence)
		}
	})
	t.Run("expired_not_cleared", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.FailedLookback = time.Hour
		insertOpenIncident(t, f.pool, core.IncidentExecutionsFailed, laneKey(testSource, testDest))
		insertMessage(t, f.pool, messageSeed{id: 80, version: core.Version16, state: core.StateFailed, execAt: f.seen.Add(-2 * time.Hour)})
		got := resultFor(t, evaluateRule(t, f.pool,
			&failedRule{ruleBase{cfg: f.cfg, kind: core.IncidentExecutionsFailed}}, f.at), laneKey(testSource, testDest))
		if got.State != ResultClear || !got.Expired {
			t.Fatalf("result = %+v", got)
		}
	})
}

func TestCommitBudgetCoverageCanonicalLowerBoundAndExpiry(t *testing.T) {
	t.Run("coverage_time_is_exclusive", func(t *testing.T) {
		f := newRuleFixture(t)
		insertRoot(t, f.pool, 89, f.seen.Add(-10*time.Hour), 89, 89)
		got := resultFor(t, evaluateRule(t, f.pool,
			&commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}, f.at), laneKey(testSource, testDest))
		if got.State != ResultClear {
			t.Fatalf("result = %+v, want clear", got)
		}
	})
	t.Run("budget_inclusive_coverage_strict_and_execution_canonical", func(t *testing.T) {
		f := newRuleFixture(t)
		insertRoot(t, f.pool, 90, f.seen.Add(-f.cfg.CommitExecutionBudget), 90, 90)
		insertRoot(t, f.pool, 91, f.seen.Add(-10*time.Hour), 91, 91)
		insertExecution(t, f.pool, 90, executionSeed{sequence: 90})
		mustExec(t, f.pool, `UPDATE message_executions SET canonical = false, orphaned_at = $1, final = false WHERE sequence_number = 90`, f.at)
		got := resultFor(t, evaluateRule(t, f.pool,
			&commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}, f.at), laneKey(testSource, testDest))
		if got.State != ResultFinding || !evidenceHas(got.Incident.Evidence, "firstMissingSequence", "90") {
			t.Fatalf("result = %+v", got)
		}
	})
	t.Run("lower_bound", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.ScanLimit = 1
		insertRoot(t, f.pool, 92, f.seen.Add(-3*time.Hour), 1, 2)
		insertRoot(t, f.pool, 93, f.seen.Add(-2*time.Hour), 3, 4)
		got := resultFor(t, evaluateRule(t, f.pool,
			&commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}, f.at), laneKey(testSource, testDest))
		if !evidenceHas(got.Incident.Evidence, "count", "at least 2") {
			t.Fatalf("evidence = %+v", got.Incident.Evidence)
		}
	})
	t.Run("expired_evidence_probe", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.CommitLookback = 3 * time.Hour
		insertRoot(t, f.pool, 94, f.seen.Add(-2*time.Hour), 1, 1)
		rule := &commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}
		finding := resultFor(t, evaluateRule(t, f.pool, rule, f.at), laneKey(testSource, testDest))
		encoded, err := json.Marshal(finding.Incident.Evidence)
		if err != nil {
			t.Fatal(err)
		}
		insertOpenIncident(t, f.pool, core.IncidentCommitUnexecuted, laneKey(testSource, testDest))
		mustExec(t, f.pool, `UPDATE incidents SET evidence = $1 WHERE kind = $2`, encoded, core.IncidentCommitUnexecuted)
		later := f.seen.Add(2 * time.Hour)
		mustExec(t, f.pool, `UPDATE chain_state SET head_time = $1, head_observed_at = $2 WHERE chain_id = 2`, later, later.Add(time.Minute))
		mustExec(t, f.pool, `UPDATE contracts SET ramps_read_block_time = $1, ramps_read_at = $2 WHERE chain_id = 2 AND role = 'router'`, later, later.Add(time.Minute))
		got := resultFor(t, evaluateRule(t, f.pool, rule, later.Add(time.Minute)), laneKey(testSource, testDest))
		if got.State != ResultClear || !got.Expired {
			t.Fatalf("result = %+v", got)
		}
	})
	t.Run("complete_evidence_fixed_is_cleared", func(t *testing.T) {
		f := newRuleFixture(t)
		insertRoot(t, f.pool, 95, f.seen.Add(-2*time.Hour), 7, 7)
		rule := &commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}
		finding := resultFor(t, evaluateRule(t, f.pool, rule, f.at), laneKey(testSource, testDest))
		encoded, err := json.Marshal(finding.Incident.Evidence)
		if err != nil {
			t.Fatal(err)
		}
		insertOpenIncident(t, f.pool, core.IncidentCommitUnexecuted, laneKey(testSource, testDest))
		mustExec(t, f.pool, `UPDATE incidents SET evidence = $1 WHERE kind = $2`, encoded, core.IncidentCommitUnexecuted)
		insertExecution(t, f.pool, 95, executionSeed{sequence: 7})
		got := resultFor(t, evaluateRule(t, f.pool, rule, f.at), laneKey(testSource, testDest))
		if got.State != ResultClear || got.Expired {
			t.Fatalf("result = %+v", got)
		}
	})
}

func TestCommitSpanLimit(t *testing.T) {
	for _, tt := range []struct {
		name      string
		extraRoot bool
		wantCount string
		wantLower bool
	}{
		{name: "sum_exactly_at_limit", wantCount: "1048576"},
		{name: "next_root_exceeds_limit", extraRoot: true, wantCount: "at least 1048576", wantLower: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newRuleFixture(t)
			insertMaxSpanRoots(t, f, int(CommitSpanLimit/4096))
			if tt.extraRoot {
				insertRoot(t, f.pool, 10_000, f.seen.Add(-90*time.Minute), CommitSpanLimit+1, CommitSpanLimit+1)
			}
			got := resultFor(t, evaluateRule(t, f.pool,
				&commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}, f.at), laneKey(testSource, testDest))
			if got.State != ResultFinding || !evidenceHas(got.Incident.Evidence, "count", tt.wantCount) {
				t.Fatalf("result = %+v", got)
			}
			if tt.wantLower != (got.Incident.Summary[:8] == "at least") {
				t.Fatalf("summary = %q, lower bound want %t", got.Incident.Summary, tt.wantLower)
			}
		})
	}
}

func TestCommitIncidentExpiredOrClearedFromWindow(t *testing.T) {
	t.Run("incomplete_evidence_all_executed_clears", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.EvidenceLimit = 1
		insertRoot(t, f.pool, 110, f.seen.Add(-2*time.Hour), 10, 10)
		insertRoot(t, f.pool, 111, f.seen.Add(-90*time.Minute), 11, 11)
		rule, finding := commitFinding(t, f)
		persistCommitFinding(t, f, finding)
		insertExecution(t, f.pool, 110, executionSeed{sequence: 10})
		insertExecution(t, f.pool, 111, executionSeed{sequence: 11})
		got := resultFor(t, evaluateRule(t, f.pool, rule, f.at), laneKey(testSource, testDest))
		if got.State != ResultClear || got.Expired {
			t.Fatalf("result = %+v, want cleared", got)
		}
	})

	t.Run("root_left_window_still_missing_expires", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.CommitLookback = 3 * time.Hour
		insertRoot(t, f.pool, 112, f.seen.Add(-2*time.Hour), 12, 12)
		rule, finding := commitFinding(t, f)
		persistCommitFinding(t, f, finding)
		later := advanceDestination(t, f, 2*time.Hour)
		got := resultFor(t, evaluateRule(t, f.pool, rule, later.Add(time.Minute)), laneKey(testSource, testDest))
		if got.State != ResultClear || !got.Expired {
			t.Fatalf("result = %+v, want expired", got)
		}
	})

	t.Run("root_left_window_then_reverted_clears", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.CommitLookback = 3 * time.Hour
		insertRoot(t, f.pool, 113, f.seen.Add(-2*time.Hour), 13, 13)
		rule, finding := commitFinding(t, f)
		persistCommitFinding(t, f, finding)
		mustExec(t, f.pool, `UPDATE commit_roots SET canonical = false, orphaned_at = $1, final = false WHERE log_index = 113`, f.at)
		later := advanceDestination(t, f, 2*time.Hour)
		got := resultFor(t, evaluateRule(t, f.pool, rule, later.Add(time.Minute)), laneKey(testSource, testDest))
		if got.State != ResultClear || got.Expired {
			t.Fatalf("result = %+v, want cleared", got)
		}
	})

	t.Run("missing_window_from_expires", func(t *testing.T) {
		f := newRuleFixture(t)
		insertOpenIncident(t, f.pool, core.IncidentCommitUnexecuted, laneKey(testSource, testDest))
		rule := &commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}
		got := resultFor(t, evaluateRule(t, f.pool, rule, f.at), laneKey(testSource, testDest))
		if got.State != ResultClear || !got.Expired {
			t.Fatalf("result = %+v, want expired", got)
		}
	})

	t.Run("aged_root_limit_reached_expires", func(t *testing.T) {
		f := newRuleFixture(t)
		f.cfg.CommitLookback = 3 * time.Hour
		f.cfg.ScanLimit = 1
		insertRoot(t, f.pool, 114, f.seen.Add(-2*time.Hour), 14, 14)
		rule, finding := commitFinding(t, f)
		persistCommitFinding(t, f, finding)
		insertExecution(t, f.pool, 114, executionSeed{sequence: 14})
		later := advanceDestination(t, f, 2*time.Hour)
		got := resultFor(t, evaluateRule(t, f.pool, rule, later.Add(time.Minute)), laneKey(testSource, testDest))
		if got.State != ResultClear || !got.Expired {
			t.Fatalf("result = %+v, want expired", got)
		}
	})
}

func TestCommitExpiryCapsSequenceSpanBeforeReadingExecutions(t *testing.T) {
	windowFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	evidence, err := json.Marshal([]core.Evidence{{Label: "windowFrom", Value: windowFrom.Format(time.RFC3339Nano)}})
	if err != nil {
		t.Fatal(err)
	}
	tx := &commitExpiryProbeTx{
		evidence: evidence,
		roots: []commitCandidate{
			{chainID: 2, blockHash: testHash(1), blockTime: windowFrom.Add(time.Hour), offramp: testAddress(1).Bytes(),
				minSequence: 1, maxSequence: CommitSpanLimit, merkleRoot: testHash(2)},
			{chainID: 2, blockHash: testHash(3), blockTime: windowFrom.Add(2 * time.Hour), offramp: testAddress(1).Bytes(),
				minSequence: CommitSpanLimit + 1, maxSequence: CommitSpanLimit + 1, merkleRoot: testHash(4)},
		},
	}
	rule := &commitRule{ruleBase{cfg: Config{CommitLookback: time.Hour, ScanLimit: 10}, kind: core.IncidentCommitUnexecuted}}
	expired, err := rule.hasExpiredEvidence(context.Background(), tx, destination{
		lane: lane{source: testSource, destID: 2},
		view: core.DestinationView{SeenUntil: windowFrom.Add(4 * time.Hour)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !expired {
		t.Fatal("span-limited expiry probe did not expire the incident")
	}
	var roots []struct {
		Min uint64 `json:"min_seq"`
		Max uint64 `json:"max_seq"`
	}
	if err := json.Unmarshal(tx.missingPayload, &roots); err != nil {
		t.Fatal(err)
	}
	var span uint64
	for _, root := range roots {
		span += root.Max - root.Min + 1
	}
	if span > CommitSpanLimit || len(roots) != 1 {
		t.Fatalf("expiry read %d sequence numbers across %d roots, cap is %d", span, len(roots), CommitSpanLimit)
	}
}

func TestLaneStatusFeeQuoterRouterAndFindingWins(t *testing.T) {
	f := newRuleFixture(t)
	setLaneStatus(t, f, true, true, false)
	mustExec(t, f.pool, `UPDATE lane_contracts SET fee_quoter_enabled = false WHERE chain_id = 1`)
	disabled := &laneStatusRule{ruleBase: ruleBase{cfg: f.cfg, kind: core.IncidentLaneDisabled}}
	if got := resultFor(t, evaluateRule(t, f.pool, disabled, f.at), laneKey(testSource, testDest)).State; got != ResultFinding {
		t.Fatalf("fee quoter disabled state = %s", got)
	}
	mustExec(t, f.pool, `UPDATE lane_contracts SET fee_quoter_enabled = NULL WHERE chain_id = 1`)
	if got := resultFor(t, evaluateRule(t, f.pool, disabled, f.at), laneKey(testSource, testDest)).State; got != ResultUnknown {
		t.Fatalf("fee quoter unknown state = %s", got)
	}
	mustExec(t, f.pool, `UPDATE lane_contracts SET fee_quoter_enabled = true, router_cursed = true WHERE chain_id = 1`)
	cursed := &laneStatusRule{ruleBase: ruleBase{cfg: f.cfg, kind: core.IncidentLaneCursed}, cursed: true}
	if got := resultFor(t, evaluateRule(t, f.pool, cursed, f.at), "chain:"+testSource.String()).State; got != ResultFinding {
		t.Fatalf("router curse state = %s", got)
	}
	// The lane-specific curse remains a lane finding even though the other side
	// reports a global curse.
	mustExec(t, f.pool, `UPDATE lane_contracts SET globally_cursed = true WHERE chain_id = 2`)
	if got := resultFor(t, evaluateRule(t, f.pool, cursed, f.at), laneKey(testSource, testDest)).State; got != ResultFinding {
		t.Fatalf("mixed curse state = %s", got)
	}
}

func TestOpenKeyNoLongerEvaluatedStaysUnknown(t *testing.T) {
	f := newRuleFixture(t)
	insertOpenIncident(t, f.pool, core.IncidentMessagesDelayed, "700-800")
	got := resultFor(t, evaluateRule(t, f.pool,
		&delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at), "700-800")
	if got.State != ResultUnknown {
		t.Fatalf("state = %s, want unknown", got.State)
	}
}

func TestDisabledRuleExpiresOpenIncidents(t *testing.T) {
	f := newRuleFixture(t)
	insertOpenIncident(t, f.pool, core.IncidentMessagesDelayed, laneKey(testSource, testDest))
	rules := configuredRules(Config{Rules: map[core.IncidentKind]bool{core.IncidentMessagesDelayed: false}}.WithDefaults())
	got := resultFor(t, evaluateRule(t, f.pool, rules[0], f.at), laneKey(testSource, testDest))
	if got.State != ResultClear || !got.Expired {
		t.Fatalf("result = %+v", got)
	}
}

func TestDisabledSourceDoesNotLabelLane(t *testing.T) {
	f := newRuleFixture(t)
	mustExec(t, f.pool, `UPDATE chains SET data_source = 'simulated', enabled = false WHERE chain_id = 1`)
	mustExec(t, f.pool, `UPDATE chains SET data_source = 'live' WHERE chain_id = 2`)
	insertMessage(t, f.pool, messageSeed{id: 100, version: core.Version20, state: core.StateSourceFinalized,
		sentAt: f.seen.Add(-3 * time.Hour), readyHead: f.seen.Add(-2 * time.Hour), readyAt: f.at.Add(-2 * time.Hour)})
	got := resultFor(t, evaluateRule(t, f.pool,
		&delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at), laneKey(testSource, testDest))
	if got.Incident.DataSource != core.DataLive {
		t.Fatalf("data source = %s, want live", got.Incident.DataSource)
	}
}

func TestSimulatedSourceLabelsLiveDestinationLane(t *testing.T) {
	f := newRuleFixture(t)
	mustExec(t, f.pool, `UPDATE chains SET data_source = 'simulated' WHERE chain_id = 1`)
	mustExec(t, f.pool, `UPDATE chains SET data_source = 'live' WHERE chain_id = 2`)
	insertMessage(t, f.pool, messageSeed{id: 101, version: core.Version20, state: core.StateSourceFinalized,
		sentAt: f.seen.Add(-3 * time.Hour), readyHead: f.seen.Add(-2 * time.Hour), readyAt: f.at.Add(-2 * time.Hour)})
	got := resultFor(t, evaluateRule(t, f.pool,
		&delayedRule{ruleBase{cfg: f.cfg, kind: core.IncidentMessagesDelayed}}, f.at), laneKey(testSource, testDest))
	if got.State != ResultFinding || got.Incident.DataSource != core.DataSimulated {
		t.Fatalf("result = %+v, want simulated finding", got)
	}
}

func commitFinding(t *testing.T, f ruleFixture) (*commitRule, Result) {
	t.Helper()
	rule := &commitRule{ruleBase{cfg: f.cfg, kind: core.IncidentCommitUnexecuted}}
	finding := resultFor(t, evaluateRule(t, f.pool, rule, f.at), laneKey(testSource, testDest))
	if finding.State != ResultFinding || !evidenceHasLabel(finding.Incident.Evidence, "windowFrom") {
		t.Fatalf("finding = %+v, want windowFrom evidence", finding)
	}
	return rule, finding
}

func persistCommitFinding(t *testing.T, f ruleFixture, finding Result) {
	t.Helper()
	encoded, err := json.Marshal(finding.Incident.Evidence)
	if err != nil {
		t.Fatal(err)
	}
	insertOpenIncident(t, f.pool, core.IncidentCommitUnexecuted, laneKey(testSource, testDest))
	mustExec(t, f.pool, `UPDATE incidents SET evidence = $1 WHERE kind = $2 AND dedup_key = $3`,
		encoded, core.IncidentCommitUnexecuted, laneKey(testSource, testDest))
}

func evidenceHasLabel(evidence []core.Evidence, label string) bool {
	for _, item := range evidence {
		if item.Label == label {
			return true
		}
	}
	return false
}

func advanceDestination(t *testing.T, f ruleFixture, by time.Duration) time.Time {
	t.Helper()
	later := f.seen.Add(by)
	mustExec(t, f.pool, `UPDATE chain_state SET head_time = $1, head_observed_at = $2 WHERE chain_id = 2`, later, later.Add(time.Minute))
	mustExec(t, f.pool, `UPDATE contracts SET ramps_read_block_time = $1, ramps_read_at = $2 WHERE chain_id = 2 AND role = 'router'`, later, later.Add(time.Minute))
	return later
}

func insertMaxSpanRoots(t *testing.T, f ruleFixture, count int) {
	t.Helper()
	mustExec(t, f.pool, `
INSERT INTO commit_roots (
 chain_id, block_hash, log_index, root_index, block_number, block_time, tx_hash,
 offramp, dest_selector, source_selector, onramp, min_seq_nr, max_seq_nr,
 merkle_root, blessed, canonical, final, observed_at, observed_source
)
SELECT 2, decode(lpad(to_hex(2000000 + gs), 64, '0'), 'hex'), gs, 0, 700,
       $1, decode(lpad(to_hex(2100000 + gs), 64, '0'), 'hex'), $2,
       $3::numeric, $4::numeric, $5, 1 + ((gs - 1) * 4096), gs * 4096,
       decode(lpad(to_hex(2200000 + gs), 64, '0'), 'hex'), true, true, true,
       $6, 'live'
FROM generate_series(1, $7::integer) gs`,
		f.seen.Add(-2*time.Hour), testAddress(1).Bytes(), testDest.String(), testSource.String(),
		testAddress(3).Bytes(), f.at, count)
}
