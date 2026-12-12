package lifecycle

import (
	"encoding/binary"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

func TestFoldStatesRulesAnomaliesAndOrphans(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	send := foldSend(2, base)
	failure1 := foldExecution(3, base.Add(time.Minute), false)
	failure2 := foldExecution(4, base.Add(2*time.Minute), false)
	success1 := foldExecution(5, base.Add(3*time.Minute), true)
	success2 := foldExecution(6, base.Add(4*time.Minute), true)
	laterFailure := foldExecution(8, base.Add(5*time.Minute), false)
	root := foldRoot(7, base.Add(90*time.Second))

	tests := []struct {
		name      string
		rows      Rows
		wantOK    bool
		state     core.MessageState
		attempts  int
		failed    int
		reorged   bool
		anomalies []core.Anomaly
		check     func(*testing.T, Summary)
	}{
		{name: "no event has no summary", wantOK: false},
		{name: "send is sent", rows: Rows{Sends: []SendRow{send}}, wantOK: true, state: core.StateSent},
		{name: "ready send is source finalized", rows: Rows{Sends: []SendRow{readySend(send, base)}}, wantOK: true, state: core.StateSourceFinalized},
		{name: "root has precedence over readiness", rows: Rows{Sends: []SendRow{readySend(send, base)}, Roots: []RootRow{root}}, wantOK: true, state: core.StateCommitted},
		{name: "last failure decides", rows: Rows{Sends: []SendRow{send}, Executions: []ExecutionRow{failure2, failure1}, Roots: []RootRow{root}}, wantOK: true, state: core.StateFailed, attempts: 2, failed: 2,
			check: func(t *testing.T, got Summary) {
				if got.ExecLogIndex != failure2.LogIndex || !got.FirstAttemptAt.Equal(failure1.BlockTime) || !got.LastAttemptAt.Equal(failure2.BlockTime) {
					t.Fatalf("failure ordering not reflected in summary: %#v", got)
				}
			}},
		{name: "first success decides over later failures", rows: Rows{Sends: []SendRow{send}, Executions: []ExecutionRow{failure1, success1, laterFailure}}, wantOK: true, state: core.StateExecuted, attempts: 3, failed: 2,
			check: func(t *testing.T, got Summary) {
				if got.ExecLogIndex != success1.LogIndex {
					t.Fatalf("deciding execution index = %d, want %d", got.ExecLogIndex, success1.LogIndex)
				}
			}},
		{name: "execution without send defines lane", rows: Rows{Executions: []ExecutionRow{failure1}}, wantOK: true, state: core.StateFailed, attempts: 1, failed: 1,
			check: func(t *testing.T, got Summary) {
				if got.SourceSelector != failure1.SourceSelector || got.DestSelector != failure1.DestSelector || !got.OrderingTime.Equal(failure1.BlockTime) {
					t.Fatalf("execution-only lane or ordering wrong: %#v", got)
				}
			}},
		{name: "execution without send orders by first attempt", rows: Rows{Executions: []ExecutionRow{success1, failure1}}, wantOK: true, state: core.StateExecuted, attempts: 2, failed: 1,
			check: func(t *testing.T, got Summary) {
				if !got.OrderingTime.Equal(failure1.BlockTime) || !got.FirstAttemptAt.Equal(failure1.BlockTime) || !got.LastAttemptAt.Equal(success1.BlockTime) {
					t.Fatalf("execution ordering times = (%s,%s,%s)", got.OrderingTime, got.FirstAttemptAt, got.LastAttemptAt)
				}
			}},
		{name: "duplicate send uses total-order first", rows: Rows{Sends: []SendRow{withSendIndex(send, 9), send}}, wantOK: true, state: core.StateSent, anomalies: []core.Anomaly{core.AnomalyDuplicateSend},
			check: func(t *testing.T, got Summary) {
				if got.SendLogIndex != send.LogIndex {
					t.Fatalf("send index = %d, want %d", got.SendLogIndex, send.LogIndex)
				}
			}},
		{name: "selector mismatch does not count", rows: Rows{Sends: []SendRow{send}, Executions: []ExecutionRow{withExecutionSource(failure1, 999)}}, wantOK: true, state: core.StateSent, anomalies: []core.Anomaly{core.AnomalySelectorMismatch}},
		{name: "destination selector mismatch does not count", rows: Rows{Sends: []SendRow{send}, Executions: []ExecutionRow{withExecutionDest(failure1, 999)}}, wantOK: true, state: core.StateSent, anomalies: []core.Anomaly{core.AnomalySelectorMismatch}},
		{name: "version mismatch does not count", rows: Rows{Sends: []SendRow{send}, Executions: []ExecutionRow{withExecutionVersion(failure1, core.Version20)}}, wantOK: true, state: core.StateSent, anomalies: []core.Anomaly{core.AnomalyVersionMismatch}},
		{name: "multiple successes use first", rows: Rows{Sends: []SendRow{send}, Executions: []ExecutionRow{success2, success1}}, wantOK: true, state: core.StateExecuted, attempts: 2, anomalies: []core.Anomaly{core.AnomalyMultipleSuccess},
			check: func(t *testing.T, got Summary) {
				if got.ExecLogIndex != success1.LogIndex {
					t.Fatalf("success index = %d, want %d", got.ExecLogIndex, success1.LogIndex)
				}
			}},
		{name: "anomalies use core order", rows: Rows{Sends: []SendRow{send, withSendIndex(send, 9)}, Executions: []ExecutionRow{
			withExecutionSource(failure1, 999), withExecutionVersion(failure2, core.Version20), success1, success2,
		}}, wantOK: true, state: core.StateExecuted, attempts: 2,
			anomalies: []core.Anomaly{core.AnomalyDuplicateSend, core.AnomalySelectorMismatch, core.AnomalyVersionMismatch, core.AnomalyMultipleSuccess}},
		{name: "canonical row plus orphan marks reorged", rows: Rows{Sends: []SendRow{send, orphanSend(withSendIndex(send, 9), base.Add(time.Hour))}}, wantOK: true, state: core.StateSent, reorged: true},
		{name: "orphan execution marks a canonical send reorged", rows: Rows{Sends: []SendRow{send}, Executions: []ExecutionRow{orphanExecution(failure1, base.Add(time.Hour))}}, wantOK: true, state: core.StateSent, reorged: true},
		{name: "only orphan rows use latest abandoned facts", rows: Rows{Sends: []SendRow{
			orphanSend(withSendIndex(send, 1), base.Add(time.Hour)),
			orphanSend(withSendIndex(send, 8), base.Add(2*time.Hour)),
		}, Executions: []ExecutionRow{orphanExecution(failure1, base.Add(3*time.Hour))}}, wantOK: true, state: core.StateOrphaned, attempts: 1, failed: 1, reorged: true,
			check: func(t *testing.T, got Summary) {
				if got.SendLogIndex != 8 || got.SourceFinal || got.SourceReady || got.CommitChainID != 0 {
					t.Fatalf("orphan facts were not selected or cleared: %#v", got)
				}
			}},
		{name: "orphan execution selection ignores earlier orphan groups", rows: Rows{Executions: []ExecutionRow{
			orphanExecution(success1, base.Add(time.Hour)), orphanExecution(failure2, base.Add(2*time.Hour)),
		}}, wantOK: true, state: core.StateOrphaned, attempts: 1, failed: 1, reorged: true,
			check: func(t *testing.T, got Summary) {
				if got.ExecLogIndex != failure2.LogIndex || got.ExecSuccess == nil || *got.ExecSuccess {
					t.Fatalf("orphan execution chosen from wrong orphan group: %#v", got)
				}
			}},
		{name: "summary copies final ready witnessed and deciding facts", rows: Rows{
			Sends: []SendRow{func() SendRow {
				row := readySend(send, base.Add(10*time.Minute))
				row.ReadyWitnessed = true
				return row
			}()},
			Executions: []ExecutionRow{func() ExecutionRow { row := success1; row.Final = true; return row }()},
			Roots:      []RootRow{func() RootRow { row := root; row.Final = true; return row }()},
		}, wantOK: true, state: core.StateExecuted, attempts: 1,
			check: func(t *testing.T, got Summary) {
				if !got.SourceFinal || !got.SourceReady || !got.SourceReadyWitnessed || !got.CommitFinal || !got.ExecFinal ||
					!got.SourceReadyHeadTime.Equal(base.Add(10*time.Minute)) || !got.SourceReadyObservedAt.Equal(base.Add(10*time.Minute)) {
					t.Fatalf("summary dropped event facts: %#v", got)
				}
			}},
		{name: "first root in total order decides", rows: Rows{Sends: []SendRow{send}, Roots: []RootRow{
			root, func() RootRow { row := foldRoot(2, base.Add(30*time.Second)); row.RootIndex = 3; return row }(),
		}}, wantOK: true, state: core.StateCommitted,
			check: func(t *testing.T, got Summary) {
				if got.CommitLogIndex != 2 || got.CommitRootIndex != 3 {
					t.Fatalf("commit selected (%d,%d), want first (2,3)", got.CommitLogIndex, got.CommitRootIndex)
				}
			}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := Fold(test.rows)
			if ok != test.wantOK {
				t.Fatalf("ok = %v, want %v", ok, test.wantOK)
			}
			if !ok {
				return
			}
			if got.State != test.state || got.Attempts != test.attempts || got.FailedAttempts != test.failed || got.Reorged != test.reorged {
				t.Fatalf("Fold state/counts = (%s,%d,%d,reorg=%v), want (%s,%d,%d,reorg=%v)",
					got.State, got.Attempts, got.FailedAttempts, got.Reorged, test.state, test.attempts, test.failed, test.reorged)
			}
			if !slices.Equal(got.Anomalies, test.anomalies) {
				t.Fatalf("anomalies = %v, want %v", got.Anomalies, test.anomalies)
			}
			if test.check != nil {
				test.check(t, got)
			}
		})
	}
}

func FuzzFold(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		rows := Rows{
			Sends:      []SendRow{foldSend(1, base), orphanSend(withSendIndex(foldSend(1, base), 4), base.Add(time.Hour))},
			Executions: []ExecutionRow{foldExecution(2, base.Add(time.Minute), false), foldExecution(3, base.Add(2*time.Minute), true)},
			Roots:      []RootRow{foldRoot(2, base.Add(90*time.Second)), withRootIndex(foldRoot(2, base.Add(90*time.Second)), 2)},
		}
		for i, value := range data {
			switch value % 3 {
			case 0:
				rows.Sends[i%len(rows.Sends)].Canonical = value&4 == 0
			case 1:
				rows.Executions[i%len(rows.Executions)].SourceSelector += core.ChainSelector(value % 2)
			case 2:
				rows.Executions[i%len(rows.Executions)].Version = []core.MessageVersion{core.Version16, core.Version20}[value%2]
			}
		}
		want, wantOK := Fold(rows)
		slices.Reverse(rows.Sends)
		slices.Reverse(rows.Executions)
		slices.Reverse(rows.Roots)
		got, gotOK := Fold(rows)
		if gotOK != wantOK || !reflect.DeepEqual(got, want) {
			t.Fatalf("fold depends on row order\nwant: %#v (%v)\ngot:  %#v (%v)", want, wantOK, got, gotOK)
		}
	})
}

func foldSend(index uint32, at time.Time) SendRow {
	sequence := uint64(10)
	return SendRow{ChainID: 1, BlockHash: foldIndexHash(index), LogIndex: index, BlockNumber: uint64(index),
		BlockTime: at, TxHash: foldIndexHash(index + 20), OnRamp: testAddress(1), Version: core.Version16,
		MessageID: foldHash(99), SourceSelector: 101, DestSelector: 202, SequenceNumber: &sequence,
		Sender: testAddress(3), Receiver: []byte{4}, FinalityMode: core.RequestFinalized, Canonical: true}
}

func foldExecution(index uint32, at time.Time, success bool) ExecutionRow {
	return ExecutionRow{ChainID: 2, BlockHash: foldIndexHash(index), LogIndex: index, BlockNumber: uint64(index),
		BlockTime: at, TxHash: foldIndexHash(index + 30), OffRamp: testAddress(2), Version: core.Version16,
		MessageID: foldHash(99), SourceSelector: 101, DestSelector: 202, SequenceNumber: 10,
		Success: success, Canonical: true}
}

func foldRoot(index uint32, at time.Time) RootRow {
	return RootRow{ChainID: 2, BlockHash: foldIndexHash(index), LogIndex: index, BlockNumber: uint64(index),
		BlockTime: at, TxHash: foldIndexHash(index + 40), OffRamp: testAddress(2),
		SourceSelector: 101, DestSelector: 202, MinSequence: 10, MaxSequence: 10, Canonical: true}
}

func readySend(row SendRow, at time.Time) SendRow {
	row.Ready, row.Final, row.ReadyBy = true, true, core.RequestFinalized
	row.ReadyBlockNumber, row.ReadyHeadTime, row.ReadyObservedAt = row.BlockNumber, at, at
	return row
}

func withSendIndex(row SendRow, index uint32) SendRow {
	row.LogIndex, row.BlockNumber, row.BlockHash = index, uint64(index), foldIndexHash(index)
	return row
}

func withExecutionSource(row ExecutionRow, selector core.ChainSelector) ExecutionRow {
	row.SourceSelector = selector
	return row
}

func withExecutionDest(row ExecutionRow, selector core.ChainSelector) ExecutionRow {
	row.DestSelector = selector
	return row
}

func withExecutionVersion(row ExecutionRow, version core.MessageVersion) ExecutionRow {
	row.Version = version
	return row
}

func orphanSend(row SendRow, at time.Time) SendRow {
	row.Canonical, row.OrphanedAt, row.Final, row.Ready = false, at, false, false
	row.ReadyBy, row.ReadyHeadTime, row.ReadyObservedAt, row.ReadyWitnessed = "", time.Time{}, time.Time{}, false
	return row
}

func orphanExecution(row ExecutionRow, at time.Time) ExecutionRow {
	row.Canonical, row.OrphanedAt, row.Final = false, at, false
	return row
}

func withRootIndex(row RootRow, index uint32) RootRow {
	row.RootIndex = index
	return row
}

func foldHash(last byte) core.Hash {
	var hash core.Hash
	hash[len(hash)-1] = last
	return hash
}

func foldIndexHash(index uint32) core.Hash {
	var hash core.Hash
	binary.BigEndian.PutUint32(hash[len(hash)-4:], index)
	return hash
}
