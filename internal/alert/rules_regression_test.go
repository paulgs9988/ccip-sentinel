package alert

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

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
