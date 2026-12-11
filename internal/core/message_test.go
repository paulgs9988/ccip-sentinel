package core

import (
	"slices"
	"testing"
	"time"
)

func TestMessageStateHelpers(t *testing.T) {
	pending := map[MessageState]bool{
		StateSent: true, StateSourceFinalized: true, StateCommitted: true, StateFailed: true,
		StateExecuted: false, StateOrphaned: false,
	}
	if len(MessageStates()) != len(pending) {
		t.Fatalf("MessageStates lists %d states, want %d", len(MessageStates()), len(pending))
	}
	for _, s := range MessageStates() {
		want, ok := pending[s]
		if !ok {
			t.Fatalf("unexpected state %q", s)
		}
		if got := s.Pending(); got != want {
			t.Errorf("%s.Pending() = %v, want %v", s, got, want)
		}
		wantProv := Observed
		if s == StateSourceFinalized {
			wantProv = Inferred
		}
		if got := s.Provenance(); got != wantProv {
			t.Errorf("%s.Provenance() = %v, want %v", s, got, wantProv)
		}
	}
}

func TestAssessMessage(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	at := t0.Add
	// A 2.0 message that was sent at t0, became ready (watched) ten minutes
	// later, and whose destination has been followed since an hour before.
	base := func() AssessInput {
		return AssessInput{
			Version:                Version20,
			State:                  StateSourceFinalized,
			SendObserved:           true,
			SentAt:                 t0,
			Requested:              RequestFinalized,
			Ready:                  true,
			ReadyAt:                at(10 * time.Minute),
			SourceExpectedFinality: 16 * time.Minute,
			Destination: DestinationView{
				Indexed:      true,
				Status:       ChainLive,
				HeadTime:     at(12 * time.Minute),
				CoverageFrom: at(-time.Hour),
			},
			Thresholds: LaneThresholds{DelayedAfter: 15 * time.Minute, StalledAfter: 2 * time.Hour},
		}
	}

	tests := []struct {
		name      string
		edit      func(*AssessInput)
		reason    AssessmentReason
		flags     []MessageFlag
		base      time.Time
		estimated bool
	}{
		{name: "on time", reason: AssessAssessed, base: at(10 * time.Minute)},
		{
			name:   "one second before due is not delayed",
			edit:   func(in *AssessInput) { in.Destination.HeadTime = at(25*time.Minute - time.Second) },
			reason: AssessAssessed, base: at(10 * time.Minute),
		},
		{
			name:   "delayed exactly when due",
			edit:   func(in *AssessInput) { in.Destination.HeadTime = at(25 * time.Minute) },
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: at(10 * time.Minute),
		},
		{
			name:   "stalled implies delayed",
			edit:   func(in *AssessInput) { in.Destination.HeadTime = at(10*time.Minute + 2*time.Hour) },
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagStalled}, base: at(10 * time.Minute),
		},
		{
			name: "ready but not watched: base is estimated from the source's finality time",
			edit: func(in *AssessInput) {
				in.ReadyAt = time.Time{}
				in.Destination.HeadTime = at(31 * time.Minute)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: at(16 * time.Minute), estimated: true,
		},
		{
			name: "estimated base one second short of due",
			edit: func(in *AssessInput) {
				in.ReadyAt = time.Time{}
				in.Destination.HeadTime = at(31*time.Minute - time.Second)
			},
			reason: AssessAssessed, base: at(16 * time.Minute), estimated: true,
		},
		{
			name: "a depth request that was not watched is measured from the send",
			edit: func(in *AssessInput) {
				in.Requested = RequestDepth
				in.ReadyAt = time.Time{}
				in.Destination.HeadTime = at(15 * time.Minute)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: t0, estimated: true,
		},
		{
			name:   "a failed message is still judged, and may be executed by anyone",
			edit:   func(in *AssessInput) { in.State = StateFailed; in.Destination.HeadTime = at(time.Hour) },
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagManualExecutionEligible},
			base: at(10 * time.Minute),
		},
		{
			name:   "executed",
			edit:   func(in *AssessInput) { in.State = StateExecuted; in.Destination.HeadTime = at(48 * time.Hour) },
			reason: AssessExecuted,
		},
		{
			name:   "executed keeps the reorged mark",
			edit:   func(in *AssessInput) { in.State = StateExecuted; in.Reorged = true },
			reason: AssessExecuted, flags: []MessageFlag{FlagReorged},
		},
		{
			name: "orphaned",
			edit: func(in *AssessInput) {
				in.State = StateOrphaned
				in.Reorged = true
				in.Destination.HeadTime = at(48 * time.Hour)
			},
			reason: AssessOrphaned, flags: []MessageFlag{FlagReorged},
		},
		{
			name: "send not observed: a failure seen on the destination only",
			edit: func(in *AssessInput) {
				in.State = StateFailed
				in.SendObserved = false
				in.SentAt = time.Time{}
				in.Ready = false
				in.ReadyAt = time.Time{}
				in.Destination.HeadTime = at(48 * time.Hour)
			},
			reason: AssessSendNotObserved, flags: []MessageFlag{FlagManualExecutionEligible},
		},
		{
			name: "not ready",
			edit: func(in *AssessInput) {
				in.State = StateSent
				in.Ready = false
				in.ReadyAt = time.Time{}
				in.Destination.HeadTime = at(48 * time.Hour)
			},
			reason: AssessNotReady,
		},
		{
			name: "destination not indexed",
			edit: func(in *AssessInput) {
				in.Destination = DestinationView{}
			},
			reason: AssessDestinationNotIndexed,
		},
		{
			name: "destination syncing",
			edit: func(in *AssessInput) {
				in.Destination.Status = ChainSyncing
				in.Destination.HeadTime = at(48 * time.Hour)
			},
			reason: AssessDestinationNotLive,
		},
		{
			name: "destination degraded",
			edit: func(in *AssessInput) {
				in.Destination.Status = ChainDegraded
				in.Destination.HeadTime = at(48 * time.Hour)
			},
			reason: AssessDestinationNotLive,
		},
		{
			name: "destination halted",
			edit: func(in *AssessInput) {
				in.Destination.Status = ChainHalted
				in.Destination.HeadTime = at(48 * time.Hour)
			},
			reason: AssessDestinationNotLive,
		},
		{
			name:   "destination live without a recorded head",
			edit:   func(in *AssessInput) { in.Destination.HeadTime = time.Time{} },
			reason: AssessDestinationNotLive,
		},
		{
			name: "sent before the destination was followed",
			edit: func(in *AssessInput) {
				in.Destination.CoverageFrom = at(time.Second)
				in.Destination.HeadTime = at(48 * time.Hour)
			},
			reason: AssessBeforeCoverage,
		},
		{
			name: "sent at the moment the destination began to be followed",
			edit: func(in *AssessInput) {
				in.Destination.CoverageFrom = t0
				in.Destination.HeadTime = at(48 * time.Hour)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagStalled}, base: at(10 * time.Minute),
		},
		{
			name:   "destination never followed",
			edit:   func(in *AssessInput) { in.Destination.CoverageFrom = time.Time{} },
			reason: AssessBeforeCoverage,
		},
		{
			name: "1.6 committed, threshold not yet passed",
			edit: func(in *AssessInput) {
				in.Version = Version16
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = time.Hour
				in.ManualExecutionThresholdKnown = true
				in.Destination.HeadTime = at(11*time.Minute + time.Hour)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: at(10 * time.Minute),
		},
		{
			name: "1.6 committed, threshold passed",
			edit: func(in *AssessInput) {
				in.Version = Version16
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = time.Hour
				in.ManualExecutionThresholdKnown = true
				in.Destination.HeadTime = at(11*time.Minute + time.Hour + time.Second)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagManualExecutionEligible},
			base: at(10 * time.Minute),
		},
		{
			name: "1.6 committed, threshold unknown",
			edit: func(in *AssessInput) {
				in.Version = Version16
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = 0
				in.Destination.HeadTime = at(3 * time.Hour)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagStalled}, base: at(10 * time.Minute),
		},
		{
			name: "1.6 committed and past the threshold while the destination is not live",
			edit: func(in *AssessInput) {
				in.Version = Version16
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = time.Hour
				in.ManualExecutionThresholdKnown = true
				in.Destination.Status = ChainSyncing
				in.Destination.HeadTime = at(3 * time.Hour)
			},
			reason: AssessDestinationNotLive, flags: []MessageFlag{FlagManualExecutionEligible},
		},
		{
			name: "2.0 has no commit rule",
			edit: func(in *AssessInput) {
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = time.Hour
				in.ManualExecutionThresholdKnown = true
				in.Destination.HeadTime = at(3 * time.Hour)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagStalled}, base: at(10 * time.Minute),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			in := base()
			if tc.edit != nil {
				tc.edit(&in)
			}
			got := AssessMessage(in)
			if got.Rule != RuleExecutionDelay {
				t.Errorf("Rule = %q, want %q", got.Rule, RuleExecutionDelay)
			}
			if got.Reason != tc.reason {
				t.Errorf("Reason = %q, want %q", got.Reason, tc.reason)
			}
			if !slices.Equal(got.Flags, tc.flags) {
				t.Errorf("Flags = %v, want %v", got.Flags, tc.flags)
			}
			for _, f := range tc.flags {
				if !got.Has(f) {
					t.Errorf("Has(%q) = false", f)
				}
			}
			if !got.Base.Equal(tc.base) || got.BaseEstimated != tc.estimated {
				t.Errorf("Base = %v (estimated %v), want %v (estimated %v)", got.Base, got.BaseEstimated, tc.base, tc.estimated)
			}
			if tc.reason == AssessAssessed {
				if want := tc.base.Add(in.Thresholds.DelayedAfter); !got.ExecutionDue.Equal(want) {
					t.Errorf("ExecutionDue = %v, want %v", got.ExecutionDue, want)
				}
				if want := tc.base.Add(in.Thresholds.StalledAfter); !got.StalledAt.Equal(want) {
					t.Errorf("StalledAt = %v, want %v", got.StalledAt, want)
				}
			} else if !got.ExecutionDue.IsZero() || !got.StalledAt.IsZero() || got.BaseEstimated {
				t.Errorf("unassessed message carries deadlines: %+v", got)
			}
		})
	}
}

func TestCoverageTime(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	const liveFrom = 1_000
	tests := []struct {
		name           string
		liveFromTime   time.Time
		unfinished     []UnfinishedBackfill
		want           time.Time
		wantCatchingUp bool
	}{
		{
			name:       "no live stream",
			unfinished: []UnfinishedBackfill{{ToBlock: 5_000, CreatedAt: t0}},
		},
		{name: "live stream only", liveFromTime: t0, want: t0},
		{
			name:         "the newest backfill that reaches into the live range decides",
			liveFromTime: t0,
			unfinished: []UnfinishedBackfill{
				{ToBlock: 2_000, CreatedAt: t0.Add(time.Hour)},
				{ToBlock: 1_500, CreatedAt: t0.Add(3 * time.Hour)},
				{ToBlock: 4_000, CreatedAt: t0.Add(2 * time.Hour)},
			},
			want:           t0.Add(3 * time.Hour),
			wantCatchingUp: true,
		},
		{
			name:           "a backfill that ends on the first live block reaches into the range",
			liveFromTime:   t0,
			unfinished:     []UnfinishedBackfill{{ToBlock: liveFrom, CreatedAt: t0.Add(time.Minute)}},
			want:           t0.Add(time.Minute),
			wantCatchingUp: true,
		},
		{
			name:         "history below the first live block changes nothing, however recently it was asked for",
			liveFromTime: t0,
			unfinished:   []UnfinishedBackfill{{ToBlock: liveFrom - 1, CreatedAt: t0.Add(24 * time.Hour)}},
			want:         t0,
		},
		{
			name:         "older history does not hide a stream that reaches into the range",
			liveFromTime: t0,
			unfinished: []UnfinishedBackfill{
				{ToBlock: 10, CreatedAt: t0.Add(5 * time.Hour)},
				{ToBlock: 1_200, CreatedAt: t0.Add(time.Hour)},
			},
			want:           t0.Add(time.Hour),
			wantCatchingUp: true,
		},
		{
			name:           "a reaching stream created before the first live block's time still means catching up",
			liveFromTime:   t0,
			unfinished:     []UnfinishedBackfill{{ToBlock: 3_000, CreatedAt: t0.Add(-time.Hour)}},
			want:           t0,
			wantCatchingUp: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, catchingUp := CoverageTime(liveFrom, tc.liveFromTime, tc.unfinished)
			if !got.Equal(tc.want) || catchingUp != tc.wantCatchingUp {
				t.Errorf("CoverageTime = %v, %v; want %v, %v", got, catchingUp, tc.want, tc.wantCatchingUp)
			}
		})
	}
}
