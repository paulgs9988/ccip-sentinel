package core

import "time"

// MessageVersion is the CCIP contract family whose events describe a message.
// The version decides what can be observed: only 1.6 has an on-chain commit.
type MessageVersion string

const (
	Version16 MessageVersion = "1.6"
	Version20 MessageVersion = "2.0"
)

// MessageState is the lifecycle state of a cross-chain message. It is computed
// from the evidence that is canonical at the moment, so it can move backwards
// when a reorganisation removes evidence. The values are part of the API
// contract.
type MessageState string

const (
	// StateSent: the source OnRamp accepted the message.
	StateSent MessageState = "sent"
	// StateSourceFinalized: the source-side condition the message asked for
	// has been reached. This is the one inferred state.
	StateSourceFinalized MessageState = "source_finalized"
	// StateCommitted: the destination OffRamp accepted a commit report whose
	// range covers the message (CCIP 1.6 only).
	StateCommitted MessageState = "committed"
	// StateFailed: execution was attempted and failed, and no successful
	// execution has been seen.
	StateFailed MessageState = "failed"
	// StateExecuted: execution succeeded on the destination chain.
	StateExecuted MessageState = "executed"
	// StateOrphaned: every event of the message was seen only on blocks that
	// are no longer canonical.
	StateOrphaned MessageState = "orphaned"
)

// MessageStates lists every state, lowest first.
func MessageStates() []MessageState {
	return []MessageState{
		StateOrphaned, StateSent, StateSourceFinalized, StateCommitted, StateFailed, StateExecuted,
	}
}

// Pending reports whether a message in this state has been seen on the
// canonical chain and has not been executed successfully.
func (s MessageState) Pending() bool {
	switch s {
	case StateSent, StateSourceFinalized, StateCommitted, StateFailed:
		return true
	case StateExecuted, StateOrphaned:
		return false
	}
	return false
}

// Provenance says how the service knows a message is in this state.
func (s MessageState) Provenance() Provenance {
	if s == StateSourceFinalized {
		return Inferred
	}
	return Observed
}

// RequestedFinalityMode is the source-side condition a message asks CCIP to
// wait for before acting on it.
type RequestedFinalityMode string

const (
	// RequestFinalized waits for the source block to be final. It is the
	// default, and the only mode of CCIP 1.6.
	RequestFinalized RequestedFinalityMode = "finalized"
	// RequestSafe waits for the chain's safe block to reach the source block.
	RequestSafe RequestedFinalityMode = "safe"
	// RequestDepth waits for a number of blocks on top of the source block.
	RequestDepth RequestedFinalityMode = "depth"
)

// MessageFlag is a condition of a message that is reported beside its state.
type MessageFlag string

const (
	// FlagDelayed: execution is overdue by the lane's first threshold.
	FlagDelayed MessageFlag = "delayed"
	// FlagStalled: execution is overdue by the lane's second threshold.
	FlagStalled MessageFlag = "stalled"
	// FlagManualExecutionEligible: the destination contract's rules allow
	// anyone to execute the message now.
	FlagManualExecutionEligible MessageFlag = "manual_execution_eligible"
	// FlagReorged: at least one event of the message was seen on a block that
	// is no longer canonical.
	FlagReorged MessageFlag = "reorged"
)

// Rule ids. Every inferred fact names the rule that produced it.
const (
	// RuleSourceReady derives StateSourceFinalized from the position of the
	// source chain and the finality the message asked for.
	RuleSourceReady = "source-ready/v1"
	// RuleExecutionDelay derives the lateness flags.
	RuleExecutionDelay = "execution-delay/v1"
)

// AssessmentReason says whether a message could be judged for lateness, and
// if not, why. "Not flagged" must never be read as "on time" when the truth
// is "cannot tell".
type AssessmentReason string

const (
	// AssessAssessed: the message was judged against the lane's thresholds.
	AssessAssessed AssessmentReason = "assessed"
	// AssessExecuted: nothing to judge, the message was executed.
	AssessExecuted AssessmentReason = "executed"
	// AssessOrphaned: no event of the message is canonical.
	AssessOrphaned AssessmentReason = "orphaned"
	// AssessSendNotObserved: the send was never seen, so there is no time to
	// measure from.
	AssessSendNotObserved AssessmentReason = "send_not_observed"
	// AssessNotReady: CCIP may not act on the message yet.
	AssessNotReady AssessmentReason = "not_ready"
	// AssessDestinationNotIndexed: the destination chain is not read, so an
	// execution could not be seen.
	AssessDestinationNotIndexed AssessmentReason = "destination_not_indexed"
	// AssessDestinationNotLive: the destination chain is read but the service
	// is behind on it, or has lost sight of it.
	AssessDestinationNotLive AssessmentReason = "destination_not_live"
	// AssessBeforeCoverage: the message was sent before the destination
	// chain's coverage time, so its execution may lie in blocks that have not
	// been read.
	AssessBeforeCoverage AssessmentReason = "before_coverage"
)

// LaneThresholds are an operator's limits for one lane. They are not protocol
// constants: CCIP promises no execution time.
type LaneThresholds struct {
	// DelayedAfter is how long after a message became ready its execution is
	// due.
	DelayedAfter time.Duration
	// StalledAfter is how long after a message became ready it counts as
	// stalled. It is longer than DelayedAfter.
	StalledAfter time.Duration
}

// DestinationView is what the service knows about the destination chain of a
// message at the moment of an assessment.
type DestinationView struct {
	// Indexed says that the chain is one the service reads.
	Indexed bool
	Status  ChainStatus
	// HeadTime is the block time of the chain's recorded head, or zero when
	// no head is recorded. Lateness is judged by this clock, not the
	// service's: it is how far the service has seen.
	HeadTime time.Time
	// CoverageFrom is the chain's coverage time (CoverageTime), or zero when
	// the chain has no live stream. The execution of a message sent before it
	// may lie in blocks the service has not read.
	CoverageFrom time.Time
	// CatchingUp says that CoverageFrom is raised for the time being by an
	// unfinished backfill (CoverageTime). AssessMessage does not read it. A
	// rule that finds nothing late among the chain's messages meanwhile has
	// not shown that nothing is late.
	CatchingUp bool
}

// UnfinishedBackfill is what CoverageTime needs to know about one backfill
// stream of a chain that has not completed.
type UnfinishedBackfill struct {
	// ToBlock is the last block of the stream's range.
	ToBlock uint64
	// CreatedAt is when the stream was created, on the service's clock.
	CreatedAt time.Time
}

// CoverageTime returns the moment from which the service's view of a chain is
// complete, and whether the chain is catching up.
//
// liveFromBlock and liveFromTime are the first block of the chain's live
// stream and that block's time: the service knows nothing of the chain before
// it. unfinished lists the chain's backfill streams that have not completed.
// A stream that lies entirely below the live stream's first block cannot hold
// the execution of a message sent after that block, and changes nothing. A
// stream that reaches into the live stream's range (the backlog of a late
// start, the history of a contract the filter gained) may hold the execution
// of any message sent before the stream existed. While such a stream is
// unfinished the chain is catching up, and its coverage time is the creation
// time of the newest of them.
//
// The result is the zero time, and not catching up, when liveFromTime is zero:
// the chain has no live stream.
func CoverageTime(liveFromBlock uint64, liveFromTime time.Time, unfinished []UnfinishedBackfill) (time.Time, bool) {
	if liveFromTime.IsZero() {
		return time.Time{}, false
	}
	coverage, catchingUp := liveFromTime, false
	for _, stream := range unfinished {
		if stream.ToBlock < liveFromBlock {
			continue
		}
		catchingUp = true
		if stream.CreatedAt.After(coverage) {
			coverage = stream.CreatedAt
		}
	}
	return coverage, catchingUp
}

// AssessInput is everything AssessMessage reads.
type AssessInput struct {
	Version MessageVersion
	State   MessageState
	// Reorged is the summary's mark that some event of the message is not
	// canonical.
	Reorged bool
	// SendObserved says that the message has a canonical send. SentAt is that
	// send's block time.
	SendObserved bool
	SentAt       time.Time
	// Requested is the finality the message asked for.
	Requested RequestedFinalityMode
	// Ready says that the source-side condition has been reached. ReadyAt is
	// when the service recorded that, or zero when it did not see it happen.
	Ready   bool
	ReadyAt time.Time
	// SourceExpectedFinality is the configured time the source chain needs to
	// finalise a block. It is used only to estimate when a message became
	// ready that the service did not see become ready.
	SourceExpectedFinality time.Duration
	// CommittedAt is the block time of the commit report that covers the
	// message, or zero when there is none (CCIP 1.6).
	CommittedAt time.Time
	// ManualExecutionThreshold is the 1.6 OffRamp's
	// permissionLessExecutionThresholdSeconds as last read from the contract.
	// It is meaningful only when ManualExecutionThresholdKnown is set.
	ManualExecutionThreshold      time.Duration
	ManualExecutionThresholdKnown bool
	Destination                   DestinationView
	Thresholds                    LaneThresholds
}

// Assessment is the result of AssessMessage. All of it is inferred.
type Assessment struct {
	// Rule is the id of the rule that produced the assessment.
	Rule   string
	Reason AssessmentReason
	// Flags holds the flags that apply, in the order delayed, stalled,
	// manual_execution_eligible, reorged.
	Flags []MessageFlag
	// Base is the time the lateness clock started, and BaseEstimated says that
	// the service did not see the message become ready and estimated that
	// time. ExecutionDue and StalledAt are Base plus the lane's thresholds.
	// All are zero unless Reason is AssessAssessed.
	Base          time.Time
	BaseEstimated bool
	ExecutionDue  time.Time
	StalledAt     time.Time
}

// Has reports whether the assessment carries the flag.
func (a Assessment) Has(flag MessageFlag) bool {
	for _, f := range a.Flags {
		if f == flag {
			return true
		}
	}
	return false
}

// AssessMessage judges one message: whether it is late, whether it may be
// executed by hand, and, when lateness cannot be judged, why not. It is a
// pure function, used by the alert evaluator and by the API alike, so that a
// message cannot be late in one place and on time in the other.
//
// A message cannot be late before CCIP may act on it, so the clock starts
// when the message became ready. Lateness is a statement about the
// destination chain and is made only when the service can see that chain: it
// is indexed, its status is live, and the message was sent at or after the
// chain's coverage time. How far the service has seen is the block time of
// the destination's recorded head.
//
// When lateness cannot be judged, Reason is the first of these that applies:
// executed, orphaned, send_not_observed, not_ready, destination_not_indexed,
// destination_not_live, before_coverage.
func AssessMessage(in AssessInput) Assessment {
	out := Assessment{Rule: RuleExecutionDelay}

	delayed, stalled := false, false
	switch {
	case in.State == StateExecuted:
		out.Reason = AssessExecuted
	case in.State == StateOrphaned:
		out.Reason = AssessOrphaned
	case !in.SendObserved:
		out.Reason = AssessSendNotObserved
	case !in.Ready:
		out.Reason = AssessNotReady
	case !in.Destination.Indexed:
		out.Reason = AssessDestinationNotIndexed
	case in.Destination.Status != ChainLive || in.Destination.HeadTime.IsZero():
		out.Reason = AssessDestinationNotLive
	case in.Destination.CoverageFrom.IsZero() || in.SentAt.Before(in.Destination.CoverageFrom):
		out.Reason = AssessBeforeCoverage
	default:
		out.Reason = AssessAssessed
		out.Base = in.ReadyAt
		if in.ReadyAt.IsZero() {
			out.BaseEstimated = true
			out.Base = in.SentAt
			if in.Requested != RequestDepth {
				out.Base = in.SentAt.Add(in.SourceExpectedFinality)
			}
		}
		out.ExecutionDue = out.Base.Add(in.Thresholds.DelayedAfter)
		out.StalledAt = out.Base.Add(in.Thresholds.StalledAfter)
		seenUntil := in.Destination.HeadTime
		delayed = !seenUntil.Before(out.ExecutionDue)
		stalled = !seenUntil.Before(out.StalledAt)
	}

	if delayed {
		out.Flags = append(out.Flags, FlagDelayed)
	}
	if stalled {
		out.Flags = append(out.Flags, FlagStalled)
	}
	if manualExecutionEligible(in) {
		out.Flags = append(out.Flags, FlagManualExecutionEligible)
	}
	if in.Reorged {
		out.Flags = append(out.Flags, FlagReorged)
	}
	return out
}

// manualExecutionEligible applies the destination contract's own rules. In
// 2.0 anyone may execute a message again once an attempt has failed. In 1.6
// that holds as well, and a committed message that nobody executed becomes
// open to anyone once the OffRamp's threshold has passed since the commit,
// measured, as the contract measures it, on the destination chain's clock.
func manualExecutionEligible(in AssessInput) bool {
	if in.State == StateFailed {
		return true
	}
	if in.Version != Version16 || in.State != StateCommitted {
		return false
	}
	if !in.ManualExecutionThresholdKnown || in.CommittedAt.IsZero() || in.Destination.HeadTime.IsZero() {
		return false
	}
	return in.Destination.HeadTime.Sub(in.CommittedAt) > in.ManualExecutionThreshold
}
