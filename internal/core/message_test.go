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
	// The service's clock is kept two seconds ahead of the chains' block
	// times, so that a test which confuses the two fails.
	svc := func(d time.Duration) time.Time { return t0.Add(d + 2*time.Second) }
	const (
		delayedAfter = 15 * time.Minute
		stalledAfter = 2 * time.Hour
	)
	// A 2.0 message that was sent at t0, was seen to become ready ten minutes
	// later, and whose destination has been followed since an hour before.
	base := func() AssessInput {
		return AssessInput{
			Version:         Version20,
			State:           StateSourceFinalized,
			SendObserved:    true,
			SentAt:          t0,
			Ready:           true,
			ReadyHeadTime:   at(10 * time.Minute),
			ReadyObservedAt: svc(10 * time.Minute),
			ReadyWitnessed:  true,
			Destination: DestinationView{
				Indexed:      true,
				Status:       ChainLive,
				SeenUntil:    at(12 * time.Minute),
				SeenAt:       svc(12 * time.Minute),
				LiveFrom:     at(-time.Hour),
				CoverageFrom: at(-time.Hour),
			},
			Thresholds: LaneThresholds{DelayedAfter: delayedAfter, StalledAfter: stalledAfter},
		}
	}
	// seen moves both clocks of the destination to d after t0.
	seen := func(in *AssessInput, d time.Duration) {
		in.Destination.SeenUntil = at(d)
		in.Destination.SeenAt = svc(d)
	}
	ready := at(10 * time.Minute)

	tests := []struct {
		name        string
		edit        func(*AssessInput)
		reason      AssessmentReason
		flags       []MessageFlag
		base        time.Time
		unwitnessed bool
	}{
		{name: "on time", reason: AssessAssessed, base: ready},
		{
			name:   "one second before due on both clocks",
			edit:   func(in *AssessInput) { seen(in, 25*time.Minute-time.Second) },
			reason: AssessAssessed, base: ready,
		},
		{
			name:   "delayed exactly when due on both clocks",
			edit:   func(in *AssessInput) { seen(in, 25*time.Minute) },
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: ready,
		},
		{
			name: "due by the service's clock, one second short by block time",
			edit: func(in *AssessInput) {
				seen(in, time.Hour)
				in.Destination.SeenUntil = at(25*time.Minute - time.Second)
			},
			reason: AssessAssessed, base: ready,
		},
		{
			name: "due by block time, one second short by the service's clock",
			edit: func(in *AssessInput) {
				seen(in, time.Hour)
				in.Destination.SeenAt = svc(25*time.Minute - time.Second)
			},
			reason: AssessAssessed, base: ready,
		},
		{
			name: "a service clock that runs half an hour slow changes nothing",
			edit: func(in *AssessInput) {
				in.ReadyObservedAt = svc(10*time.Minute - 30*time.Minute)
				in.Destination.SeenAt = svc(12*time.Minute - 30*time.Minute)
			},
			reason: AssessAssessed, base: ready,
		},
		{
			name: "a service clock set forward after the message became ready does not make it late",
			edit: func(in *AssessInput) {
				in.Destination.SeenAt = svc(12*time.Minute + 5*time.Hour)
			},
			reason: AssessAssessed, base: ready,
		},
		{
			name: "a source head that stood still for three hours does not make it late",
			edit: func(in *AssessInput) {
				in.ReadyHeadTime = at(-3 * time.Hour)
			},
			reason: AssessAssessed, base: at(-3 * time.Hour),
		},
		{
			name: "a destination head that stands still holds the flag back",
			edit: func(in *AssessInput) {
				in.Destination.SeenAt = svc(3 * time.Hour)
			},
			reason: AssessAssessed, base: ready,
		},
		{
			name:   "stalled implies delayed",
			edit:   func(in *AssessInput) { seen(in, 10*time.Minute+stalledAfter) },
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagStalled}, base: ready,
		},
		{
			name:   "one second before stalled",
			edit:   func(in *AssessInput) { seen(in, 10*time.Minute+stalledAfter-time.Second) },
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: ready,
		},
		{
			name: "already ready when first seen: judged from the moment it was seen, and labelled",
			edit: func(in *AssessInput) {
				in.ReadyWitnessed = false
				seen(in, 25*time.Minute)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: ready, unwitnessed: true,
		},
		{
			name: "already ready when first seen, hours after the send: not late until watched for the threshold",
			edit: func(in *AssessInput) {
				in.ReadyWitnessed = false
				in.ReadyHeadTime = at(5 * time.Hour)
				in.ReadyObservedAt = svc(5 * time.Hour)
				seen(in, 5*time.Hour+delayedAfter-time.Second)
			},
			reason: AssessAssessed, base: at(5 * time.Hour), unwitnessed: true,
		},
		{
			name: "a failed message is still judged, and waits for someone to execute it",
			edit: func(in *AssessInput) {
				in.State = StateFailed
				seen(in, 25*time.Minute)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagManualExecutionEligible}, base: ready,
		},
		{
			name:   "executed",
			edit:   func(in *AssessInput) { in.State = StateExecuted; seen(in, 24*time.Hour) },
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
				seen(in, 24*time.Hour)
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
				in.ReadyHeadTime, in.ReadyObservedAt = time.Time{}, time.Time{}
				seen(in, 24*time.Hour)
			},
			reason: AssessSendNotObserved, flags: []MessageFlag{FlagManualExecutionEligible},
		},
		{
			name: "not ready",
			edit: func(in *AssessInput) {
				in.State = StateSent
				in.Ready = false
				in.ReadyHeadTime, in.ReadyObservedAt = time.Time{}, time.Time{}
				seen(in, 24*time.Hour)
			},
			reason: AssessNotReady,
		},
		{
			name: "ready without a block time is not judged",
			edit: func(in *AssessInput) {
				in.ReadyHeadTime = time.Time{}
				seen(in, 24*time.Hour)
			},
			reason: AssessNotReady,
		},
		{
			name: "ready without an observation time is not judged",
			edit: func(in *AssessInput) {
				in.ReadyObservedAt = time.Time{}
				seen(in, 24*time.Hour)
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
			name:   "destination syncing",
			edit:   func(in *AssessInput) { in.Destination.Status = ChainSyncing; seen(in, 24*time.Hour) },
			reason: AssessDestinationNotLive,
		},
		{
			name:   "destination degraded",
			edit:   func(in *AssessInput) { in.Destination.Status = ChainDegraded; seen(in, 24*time.Hour) },
			reason: AssessDestinationNotLive,
		},
		{
			name:   "destination halted",
			edit:   func(in *AssessInput) { in.Destination.Status = ChainHalted; seen(in, 24*time.Hour) },
			reason: AssessDestinationNotLive,
		},
		{
			name:   "destination status unknown",
			edit:   func(in *AssessInput) { in.Destination.Status = ChainUnknown; seen(in, 24*time.Hour) },
			reason: AssessDestinationNotLive,
		},
		{
			name: "destination live without a recorded head",
			edit: func(in *AssessInput) {
				in.Destination.SeenUntil, in.Destination.SeenAt = time.Time{}, time.Time{}
			},
			reason: AssessDestinationNotLive,
		},
		{
			name: "destination head without an observation time",
			edit: func(in *AssessInput) {
				seen(in, 24*time.Hour)
				in.Destination.SeenAt = time.Time{}
			},
			reason: AssessDestinationNotLive,
		},
		{
			name: "destination holds a quarantined execution",
			edit: func(in *AssessInput) {
				in.Destination.Incomplete = true
				seen(in, 24*time.Hour)
			},
			reason: AssessDestinationIncomplete,
		},
		{
			name: "sent before the destination was followed",
			edit: func(in *AssessInput) {
				in.Destination.LiveFrom = at(time.Second)
				in.Destination.CoverageFrom = at(time.Second)
				seen(in, 24*time.Hour)
			},
			reason: AssessBeforeCoverage,
		},
		{
			name: "sent at the moment the destination began to be followed",
			edit: func(in *AssessInput) {
				in.Destination.LiveFrom = t0
				in.Destination.CoverageFrom = t0
				seen(in, 25*time.Minute)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: ready,
		},
		{
			name: "destination never followed",
			edit: func(in *AssessInput) {
				in.Destination.LiveFrom, in.Destination.CoverageFrom = time.Time{}, time.Time{}
				seen(in, 24*time.Hour)
			},
			reason: AssessBeforeCoverage,
		},
		{
			name: "sent before the coverage time a backfill raises for now",
			edit: func(in *AssessInput) {
				in.Destination.CatchingUp = true
				in.Destination.CoverageFrom = at(time.Second)
				seen(in, 24*time.Hour)
			},
			reason: AssessDestinationCatchingUp,
		},
		{
			name: "catching up, and sent at the raised coverage time: judged",
			edit: func(in *AssessInput) {
				in.Destination.CatchingUp = true
				in.Destination.CoverageFrom = t0
				seen(in, 25*time.Minute)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: ready,
		},
		{
			name: "catching up with a coverage time that is not known",
			edit: func(in *AssessInput) {
				in.Destination.CatchingUp = true
				in.Destination.CoverageFrom = time.Time{}
				seen(in, 24*time.Hour)
			},
			reason: AssessDestinationCatchingUp,
		},
		{
			name: "a quarantined execution is reported before coverage is",
			edit: func(in *AssessInput) {
				in.Destination.Incomplete = true
				in.Destination.LiveFrom = at(time.Hour)
			},
			reason: AssessDestinationIncomplete,
		},
		{
			name: "1.6 committed, threshold not yet passed",
			edit: func(in *AssessInput) {
				in.Version = Version16
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = time.Hour
				in.ManualExecutionThresholdKnown = true
			},
			reason: AssessAssessed, base: ready,
		},
		{
			name: "1.6 committed, exactly at the threshold: the contract asks for more",
			edit: func(in *AssessInput) {
				in.Version = Version16
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = time.Hour
				in.ManualExecutionThresholdKnown = true
				seen(in, 71*time.Minute)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed}, base: ready,
		},
		{
			name: "1.6 committed, threshold passed",
			edit: func(in *AssessInput) {
				in.Version = Version16
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = time.Hour
				in.ManualExecutionThresholdKnown = true
				seen(in, 71*time.Minute+time.Second)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagManualExecutionEligible}, base: ready,
		},
		{
			name: "1.6 committed, threshold unknown",
			edit: func(in *AssessInput) {
				in.Version = Version16
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = time.Hour
				seen(in, 3*time.Hour)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagStalled}, base: ready,
		},
		{
			name: "1.6 committed and past the threshold while the destination is not live",
			edit: func(in *AssessInput) {
				in.Version = Version16
				in.State = StateCommitted
				in.CommittedAt = at(11 * time.Minute)
				in.ManualExecutionThreshold = time.Hour
				in.ManualExecutionThresholdKnown = true
				in.Destination.Status = ChainDegraded
				seen(in, 3*time.Hour)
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
				seen(in, 3*time.Hour)
			},
			reason: AssessAssessed, flags: []MessageFlag{FlagDelayed, FlagStalled}, base: ready,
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
			if tc.reason != AssessAssessed {
				if !got.Base.IsZero() || got.BaseWitnessed || !got.ExecutionDue.IsZero() || !got.StalledAt.IsZero() {
					t.Errorf("a message that was not judged carries deadlines: %+v", got)
				}
				if got.Has(FlagDelayed) || got.Has(FlagStalled) {
					t.Errorf("a message that was not judged is flagged late: %v", got.Flags)
				}
				return
			}
			if !got.Base.Equal(tc.base) || got.BaseWitnessed == tc.unwitnessed {
				t.Errorf("Base = %v (witnessed %v), want %v (witnessed %v)",
					got.Base, got.BaseWitnessed, tc.base, !tc.unwitnessed)
			}
			if want := tc.base.Add(delayedAfter); !got.ExecutionDue.Equal(want) {
				t.Errorf("ExecutionDue = %v, want %v", got.ExecutionDue, want)
			}
			if want := tc.base.Add(stalledAfter); !got.StalledAt.Equal(want) {
				t.Errorf("StalledAt = %v, want %v", got.StalledAt, want)
			}
		})
	}
}

func TestAssessmentReasonsAndAnomaliesAreListedOnce(t *testing.T) {
	reasons := AssessmentReasons()
	if len(reasons) != 10 || reasons[len(reasons)-1] != AssessAssessed {
		t.Fatalf("AssessmentReasons = %v, want ten reasons ending in %q", reasons, AssessAssessed)
	}
	seenReasons := map[AssessmentReason]bool{}
	for _, r := range reasons {
		if r == "" || seenReasons[r] {
			t.Errorf("reason %q is empty or listed twice", r)
		}
		seenReasons[r] = true
	}
	anomalies := Anomalies()
	if len(anomalies) != 4 {
		t.Fatalf("Anomalies = %v, want four", anomalies)
	}
	seenAnomalies := map[Anomaly]bool{}
	for _, a := range anomalies {
		if a == "" || seenAnomalies[a] {
			t.Errorf("anomaly %q is empty or listed twice", a)
		}
		seenAnomalies[a] = true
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
			unfinished: []UnfinishedBackfill{{ToBlock: 5_000, HeadTime: t0}},
		},
		{name: "live stream only", liveFromTime: t0, want: t0},
		{
			name:         "the newest head among the backfills that reach into the live range decides",
			liveFromTime: t0,
			unfinished: []UnfinishedBackfill{
				{ToBlock: 2_000, HeadTime: t0.Add(time.Hour)},
				{ToBlock: 1_500, HeadTime: t0.Add(3 * time.Hour)},
				{ToBlock: 4_000, HeadTime: t0.Add(2 * time.Hour)},
			},
			want:           t0.Add(3 * time.Hour),
			wantCatchingUp: true,
		},
		{
			name:           "a backfill that ends on the first live block reaches into the range",
			liveFromTime:   t0,
			unfinished:     []UnfinishedBackfill{{ToBlock: liveFrom, HeadTime: t0.Add(time.Minute)}},
			want:           t0.Add(time.Minute),
			wantCatchingUp: true,
		},
		{
			name:         "history below the first live block changes nothing, however recently it was asked for",
			liveFromTime: t0,
			unfinished:   []UnfinishedBackfill{{ToBlock: liveFrom - 1, HeadTime: t0.Add(24 * time.Hour)}},
			want:         t0,
		},
		{
			name:         "history below the first live block changes nothing, even without a head time",
			liveFromTime: t0,
			unfinished:   []UnfinishedBackfill{{ToBlock: liveFrom - 1}},
			want:         t0,
		},
		{
			name:         "older history does not hide a stream that reaches into the range",
			liveFromTime: t0,
			unfinished: []UnfinishedBackfill{
				{ToBlock: 10, HeadTime: t0.Add(5 * time.Hour)},
				{ToBlock: 1_200, HeadTime: t0.Add(time.Hour)},
			},
			want:           t0.Add(time.Hour),
			wantCatchingUp: true,
		},
		{
			name:           "a reaching stream whose head is older than the first live block still means catching up",
			liveFromTime:   t0,
			unfinished:     []UnfinishedBackfill{{ToBlock: 3_000, HeadTime: t0.Add(-time.Hour)}},
			want:           t0,
			wantCatchingUp: true,
		},
		{
			name:         "a reaching stream without a head time makes the coverage time unknown",
			liveFromTime: t0,
			unfinished: []UnfinishedBackfill{
				{ToBlock: 2_000, HeadTime: t0.Add(time.Hour)},
				{ToBlock: 3_000},
			},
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

func TestDestinationFactsView(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	headTime, headSeen := t0.Add(10*time.Minute), t0.Add(10*time.Minute+3*time.Second)
	liveFrom := t0.Add(-time.Hour)
	// A chain that is read through its recorded head, with the list of its
	// OffRamps read after that head was recorded.
	base := func() DestinationFacts {
		return DestinationFacts{
			Indexed:        true,
			Status:         ChainLive,
			HeadKnown:      true,
			HeadNumber:     500,
			HeadTime:       headTime,
			HeadObservedAt: headSeen,
			LiveKnown:      true,
			LiveNextBlock:  501,
			LiveFromBlock:  100,
			LiveFromTime:   liveFrom,
			RampsReadTime:  headTime.Add(time.Second),
			RampsReadAt:    headSeen.Add(time.Second),
		}
	}
	seen := DestinationView{
		Indexed: true, Status: ChainLive, SeenUntil: headTime, SeenAt: headSeen,
		LiveFrom: liveFrom, CoverageFrom: liveFrom,
	}
	unseen := DestinationView{Indexed: true, Status: ChainLive, LiveFrom: liveFrom, CoverageFrom: liveFrom}

	tests := []struct {
		name   string
		change func(*DestinationFacts)
		want   func(DestinationView) DestinationView
		from   DestinationView
	}{
		{name: "read through the head, ramps read since", change: func(*DestinationFacts) {}, from: seen},
		{
			name: "a chain that is not indexed has no view",
			change: func(f *DestinationFacts) {
				f.Indexed, f.Status, f.QuarantinedExecution = false, ChainUnknown, true
			},
			from: DestinationView{Status: ChainUnknown, Incomplete: true},
		},
		{
			name:   "the status is passed on, whatever it is",
			change: func(f *DestinationFacts) { f.Status = ChainDegraded },
			from:   seen,
			want:   func(v DestinationView) DestinationView { v.Status = ChainDegraded; return v },
		},
		{
			name: "an older read of the ramps bounds what was seen, on the chain's clock",
			change: func(f *DestinationFacts) {
				f.RampsReadTime = headTime.Add(-40 * time.Second)
			},
			from: seen,
			want: func(v DestinationView) DestinationView {
				v.SeenUntil = headTime.Add(-40 * time.Second)
				return v
			},
		},
		{
			name: "and on the service's clock, each clock for itself",
			change: func(f *DestinationFacts) {
				f.RampsReadAt = headSeen.Add(-25 * time.Second)
			},
			from: seen,
			want: func(v DestinationView) DestinationView {
				v.SeenAt = headSeen.Add(-25 * time.Second)
				return v
			},
		},
		{
			name: "both bounds at once",
			change: func(f *DestinationFacts) {
				f.RampsReadTime = headTime.Add(-time.Minute)
				f.RampsReadAt = headSeen.Add(-2 * time.Minute)
			},
			from: seen,
			want: func(v DestinationView) DestinationView {
				v.SeenUntil, v.SeenAt = headTime.Add(-time.Minute), headSeen.Add(-2*time.Minute)
				return v
			},
		},
		{
			name:   "a live stream that has not read the recorded head has seen nothing for certain",
			change: func(f *DestinationFacts) { f.LiveNextBlock = 500 },
			from:   unseen,
		},
		{
			name:   "far behind the head",
			change: func(f *DestinationFacts) { f.LiveNextBlock = 120 },
			from:   unseen,
		},
		{
			name:   "ahead of the recorded head is read through it",
			change: func(f *DestinationFacts) { f.LiveNextBlock = 900 },
			from:   seen,
		},
		{
			name:   "no recorded head",
			change: func(f *DestinationFacts) { f.HeadKnown = false },
			from:   unseen,
		},
		{
			name:   "a head without a block time",
			change: func(f *DestinationFacts) { f.HeadTime = time.Time{} },
			from:   unseen,
		},
		{
			name:   "a head without the time it was recorded",
			change: func(f *DestinationFacts) { f.HeadObservedAt = time.Time{} },
			from:   unseen,
		},
		{
			name:   "the ramps were never read",
			change: func(f *DestinationFacts) { f.RampsReadTime, f.RampsReadAt = time.Time{}, time.Time{} },
			from:   unseen,
		},
		{
			name:   "a ramp read without a block time",
			change: func(f *DestinationFacts) { f.RampsReadTime = time.Time{} },
			from:   unseen,
		},
		{
			name:   "a ramp read without the time it was made",
			change: func(f *DestinationFacts) { f.RampsReadAt = time.Time{} },
			from:   unseen,
		},
		{
			name:   "no live stream: nothing is covered and nothing was seen",
			change: func(f *DestinationFacts) { f.LiveKnown = false },
			from:   DestinationView{Indexed: true, Status: ChainLive},
		},
		{
			name:   "an OffRamp that is not followed yet makes the coverage unknown",
			change: func(f *DestinationFacts) { f.UnfollowedOffRamp = true },
			from:   seen,
			want: func(v DestinationView) DestinationView {
				v.CoverageFrom, v.CatchingUp = time.Time{}, true
				return v
			},
		},
		{
			name: "a backfill that reaches into the live range raises the coverage time",
			change: func(f *DestinationFacts) {
				f.Unfinished = []UnfinishedBackfill{
					{ToBlock: 99, HeadTime: t0.Add(time.Hour)},
					{ToBlock: 400, HeadTime: t0.Add(5 * time.Minute)},
				}
			},
			from: seen,
			want: func(v DestinationView) DestinationView {
				v.CoverageFrom, v.CatchingUp = t0.Add(5*time.Minute), true
				return v
			},
		},
		{
			name: "an unfollowed OffRamp outweighs a known coverage time",
			change: func(f *DestinationFacts) {
				f.Unfinished = []UnfinishedBackfill{{ToBlock: 400, HeadTime: t0.Add(5 * time.Minute)}}
				f.UnfollowedOffRamp = true
			},
			from: seen,
			want: func(v DestinationView) DestinationView {
				v.CoverageFrom, v.CatchingUp = time.Time{}, true
				return v
			},
		},
		{
			name:   "a quarantined execution makes the view incomplete",
			change: func(f *DestinationFacts) { f.QuarantinedExecution = true },
			from:   seen,
			want:   func(v DestinationView) DestinationView { v.Incomplete = true; return v },
		},
		{
			name:   "so does an OffRamp that cannot be read",
			change: func(f *DestinationFacts) { f.UnreadableOffRamp = true },
			from:   seen,
			want:   func(v DestinationView) DestinationView { v.Incomplete = true; return v },
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			facts := base()
			test.change(&facts)
			want := test.from
			if test.want != nil {
				want = test.want(want)
			}
			if got := facts.View(); got != want {
				t.Fatalf("View() = %+v\nwant     %+v", got, want)
			}
		})
	}
}

// A message that would be late is not judged while an OffRamp of its
// destination is known and not followed, and is judged again once it is.
func TestUnfollowedOffRampStopsTheJudgement(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	facts := DestinationFacts{
		Indexed: true, Status: ChainLive,
		HeadKnown: true, HeadNumber: 500, HeadTime: t0.Add(time.Hour), HeadObservedAt: t0.Add(time.Hour),
		LiveKnown: true, LiveNextBlock: 501, LiveFromBlock: 100, LiveFromTime: t0.Add(-time.Hour),
		RampsReadTime: t0.Add(time.Hour), RampsReadAt: t0.Add(time.Hour),
	}
	in := AssessInput{
		Version: Version20, State: StateSourceFinalized, SendObserved: true, SentAt: t0,
		Ready: true, ReadyHeadTime: t0.Add(time.Minute), ReadyObservedAt: t0.Add(time.Minute),
		Thresholds: LaneThresholds{DelayedAfter: 15 * time.Minute, StalledAfter: 2 * time.Hour},
	}

	in.Destination = facts.View()
	if got := AssessMessage(in); got.Reason != AssessAssessed || !got.Has(FlagDelayed) {
		t.Fatalf("followed: reason %q, flags %v; want assessed and delayed", got.Reason, got.Flags)
	}
	facts.UnfollowedOffRamp = true
	in.Destination = facts.View()
	if got := AssessMessage(in); got.Reason != AssessDestinationCatchingUp || got.Has(FlagDelayed) {
		t.Fatalf("unfollowed: reason %q, flags %v; want destination_catching_up and no flag", got.Reason, got.Flags)
	}
	// The ramps were last read before the message was due: nothing is known
	// of an OffRamp named since, so the message is not late yet.
	facts.UnfollowedOffRamp = false
	facts.RampsReadTime, facts.RampsReadAt = t0.Add(10*time.Minute), t0.Add(10*time.Minute)
	in.Destination = facts.View()
	if got := AssessMessage(in); got.Reason != AssessAssessed || got.Has(FlagDelayed) {
		t.Fatalf("stale ramp read: reason %q, flags %v; want assessed and no flag", got.Reason, got.Flags)
	}
}
