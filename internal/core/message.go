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
	// has been reached, which is the earliest moment at which CCIP's default
	// verifier (in 1.6, its commit process) may act on the message. This is
	// the one inferred state.
	StateSourceFinalized MessageState = "source_finalized"
	// StateCommitted: the destination OffRamp accepted a commit report whose
	// range covers the message (CCIP 1.6 only).
	StateCommitted MessageState = "committed"
	// StateFailed: the destination OffRamp recorded a failed execution and no
	// successful one has been seen. In 2.0 that does not show that the
	// message or its receiver is at fault: anyone may call execute, and a
	// call with wrong verifier data is recorded as a failure as well.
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
	// RuleLaneStatus derives whether a side of a lane is enabled or cursed
	// from the answers of the contracts that gate it.
	RuleLaneStatus = "lane-status/v1"
)

// Anomaly names something the protocol rules out and the fold of a message's
// events saw anyway. A summary lists its anomalies; none of them changes the
// state.
type Anomaly string

const (
	// AnomalyDuplicateSend: more than one canonical send carries the message
	// id.
	AnomalyDuplicateSend Anomaly = "duplicate_send"
	// AnomalySelectorMismatch: a canonical execution names another source
	// chain than the send, or was seen on a chain that is not the send's
	// destination. It does not count as an attempt.
	AnomalySelectorMismatch Anomaly = "selector_mismatch"
	// AnomalyVersionMismatch: a canonical execution was emitted by a contract
	// of another family than the send's. It does not count as an attempt.
	AnomalyVersionMismatch Anomaly = "version_mismatch"
	// AnomalyMultipleSuccess: more than one canonical execution of the
	// message succeeded.
	AnomalyMultipleSuccess Anomaly = "multiple_success"
)

// Anomalies lists every anomaly, in the order a summary lists them.
func Anomalies() []Anomaly {
	return []Anomaly{
		AnomalyDuplicateSend, AnomalySelectorMismatch, AnomalyVersionMismatch, AnomalyMultipleSuccess,
	}
}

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
	// AssessDestinationIncomplete: the service's record of executions on the
	// destination chain has a hole it knows of. The chain holds a quarantined
	// log of an execution event, or its Router names an OffRamp for the
	// message's source chain that the service cannot read. The message may
	// have been executed where the service cannot see it.
	AssessDestinationIncomplete AssessmentReason = "destination_incomplete"
	// AssessBeforeCoverage: the message was sent before the destination
	// chain's live stream began, so its execution may lie in blocks that will
	// never be read.
	AssessBeforeCoverage AssessmentReason = "before_coverage"
	// AssessDestinationCatchingUp: the message was sent before the coverage
	// time that an unfinished backfill of the destination chain raises for
	// the time being, so its execution may lie in blocks that have not been
	// read yet.
	AssessDestinationCatchingUp AssessmentReason = "destination_catching_up"
)

// AssessmentReasons lists every reason, in the order AssessMessage tries
// them, with AssessAssessed last.
func AssessmentReasons() []AssessmentReason {
	return []AssessmentReason{
		AssessExecuted, AssessOrphaned, AssessSendNotObserved, AssessNotReady,
		AssessDestinationNotIndexed, AssessDestinationNotLive, AssessDestinationIncomplete,
		AssessBeforeCoverage, AssessDestinationCatchingUp, AssessAssessed,
	}
}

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
	// SeenUntil and SeenAt say how far the service has seen the chain, on the
	// chain's clock and on its own: every log of every OffRamp the chain's
	// Router named has been read in the blocks produced up to SeenUntil, and
	// that was established no earlier than SeenAt. Both are zero when the
	// service cannot say so (DestinationFacts.View).
	SeenUntil time.Time
	SeenAt    time.Time
	// LiveFrom is the block time of the first block of the chain's live
	// stream, or zero when the chain has none. The service will never read
	// what happened on the chain before it, unless asked to.
	LiveFrom time.Time
	// CoverageFrom is the chain's coverage time, as CoverageTime computes it.
	// It equals LiveFrom unless the chain is catching up. The execution of a
	// message sent before it may lie in blocks the service has not read.
	CoverageFrom time.Time
	// CatchingUp says that CoverageFrom is raised for the time being by an
	// unfinished backfill (CoverageTime). A rule that finds nothing late
	// among the chain's messages meanwhile has not shown that nothing is
	// late.
	CatchingUp bool
	// Incomplete says that the service's record of executions on the chain
	// has a hole it knows of: a quarantined log whose first topic is that of
	// an execution event, or an OffRamp for the lane's source chain that it
	// cannot read. No message of the lane is judged late meanwhile.
	Incomplete bool
}

// UnfinishedBackfill is what CoverageTime needs to know about one backfill
// stream of a chain that has not completed.
type UnfinishedBackfill struct {
	// ToBlock is the last block of the stream's range.
	ToBlock uint64
	// HeadTime is the block time of the chain's recorded head when the stream
	// was created, or zero when no head was recorded then. The stream's range
	// ends at or below that head, so no block in it is newer.
	HeadTime time.Time
}

// CoverageTime returns the moment from which the service's view of a chain is
// complete, and whether the chain is catching up. Both the inputs and the
// result are block times of that chain: no clock of the service is involved.
//
// liveFromBlock and liveFromTime are the first block of the chain's live
// stream and that block's time: the service knows nothing of the chain before
// it. unfinished lists the chain's backfill streams that have not completed.
// A stream that lies entirely below the live stream's first block cannot hold
// the execution of a message sent after that block, and changes nothing. A
// stream that reaches into the live stream's range (the backlog of a late
// start, the history of a contract the filter gained) may hold the execution
// of any message sent before the newest block of its range was produced.
// While such a stream is unfinished the chain is catching up, and its
// coverage time is the latest head time among those streams: a message sent
// at or after it was sent when every block of those ranges already existed.
//
// The result is the zero time, and not catching up, when liveFromTime is zero:
// the chain has no live stream. It is the zero time, and catching up, when a
// stream that reaches into the live range has no head time: the coverage time
// is not known, and no message of the chain can be judged.
func CoverageTime(liveFromBlock uint64, liveFromTime time.Time, unfinished []UnfinishedBackfill) (time.Time, bool) {
	if liveFromTime.IsZero() {
		return time.Time{}, false
	}
	coverage, catchingUp, known := liveFromTime, false, true
	for _, stream := range unfinished {
		if stream.ToBlock < liveFromBlock {
			continue
		}
		catchingUp = true
		if stream.HeadTime.IsZero() {
			known = false
		}
		if stream.HeadTime.After(coverage) {
			coverage = stream.HeadTime
		}
	}
	if !known {
		return time.Time{}, true
	}
	return coverage, catchingUp
}

// DestinationFacts is what is stored about the destination chain of a lane
// that decides how far the service has seen it. View turns the facts into a
// DestinationView. The alert evaluator and the API each load these facts with
// a query of their own and leave the judgement to View, so that the two
// cannot disagree. All but the two facts about OffRamps are the same for
// every lane into the chain.
type DestinationFacts struct {
	// Indexed says that the chain is one the service reads.
	Indexed bool
	Status  ChainStatus
	// HeadKnown says that a head is recorded for the chain. HeadNumber is its
	// height, HeadTime its block time, and HeadObservedAt the service's clock
	// when it was recorded.
	HeadKnown      bool
	HeadNumber     uint64
	HeadTime       time.Time
	HeadObservedAt time.Time
	// LiveKnown says that the chain has a live stream. LiveNextBlock is the
	// first block the stream has not ingested, LiveFromBlock its first block
	// and LiveFromTime that block's time.
	LiveKnown     bool
	LiveNextBlock uint64
	LiveFromBlock uint64
	LiveFromTime  time.Time
	// Unfinished lists the chain's backfill streams that have not completed.
	Unfinished []UnfinishedBackfill
	// RampsReadTime and RampsReadAt say when the list of OffRamps was last
	// read from the chain's Router with every pair it named on record: the
	// time of the block the read was made at, and the service's clock. An
	// OffRamp the Router has named since is one the service knows nothing
	// of. Both are zero when no such read is recorded, and when the record
	// is void: a reorganisation recorded after the read reaches below its
	// block, so the list may have been read on blocks that were replaced.
	RampsReadTime time.Time
	RampsReadAt   time.Time
	// UnfollowedOffRamp says that an OffRamp of a supported kind is on record
	// for the lane's source chain whose address is not in the filter stored
	// with the chain's live stream: its logs are not being read yet.
	UnfollowedOffRamp bool
	// UnreadableOffRamp says that the Router, as last read, names an OffRamp
	// for the lane's source chain that the service cannot read: its kind is
	// not supported, and it is not one of the older kinds that cannot execute
	// a message the service follows.
	UnreadableOffRamp bool
	// QuarantinedExecution says that the chain holds a quarantined log whose
	// first topic is that of an execution event.
	QuarantinedExecution bool
}

// View says how far the service has seen the chain.
//
// The service has seen the chain up to its recorded head only when the live
// stream has ingested every block up to that head (LiveNextBlock is above
// HeadNumber). The recorded head alone does not say so: a position is
// recorded before the blocks below it are read. And it has seen the chain
// only as far as it knows the chain's OffRamps: an execution on an OffRamp
// the Router named after the last read of its list is in no log the service
// asked for. SeenUntil and SeenAt are therefore the earlier of the recorded
// head and that read, each on its own clock, and zero when either is missing
// or the live stream is behind the head.
//
// An OffRamp that is on record and not followed yet makes the coverage time
// unknown and the chain catching up: its logs will be read, from the first
// block of the live stream, once it is followed. An OffRamp the service
// cannot read makes the view incomplete for as long as the Router names it.
func (f DestinationFacts) View() DestinationView {
	view := DestinationView{
		Indexed: f.Indexed, Status: f.Status,
		Incomplete: f.QuarantinedExecution || f.UnreadableOffRamp,
	}
	if !f.Indexed {
		return view
	}
	if f.LiveKnown {
		view.LiveFrom = f.LiveFromTime
		view.CoverageFrom, view.CatchingUp = CoverageTime(f.LiveFromBlock, f.LiveFromTime, f.Unfinished)
		if f.UnfollowedOffRamp && !f.LiveFromTime.IsZero() {
			view.CoverageFrom, view.CatchingUp = time.Time{}, true
		}
	}
	caughtUp := f.HeadKnown && f.LiveKnown && f.LiveNextBlock > f.HeadNumber
	if !caughtUp || f.HeadTime.IsZero() || f.HeadObservedAt.IsZero() ||
		f.RampsReadTime.IsZero() || f.RampsReadAt.IsZero() {
		return view
	}
	view.SeenUntil, view.SeenAt = f.HeadTime, f.HeadObservedAt
	if f.RampsReadTime.Before(view.SeenUntil) {
		view.SeenUntil = f.RampsReadTime
	}
	if f.RampsReadAt.Before(view.SeenAt) {
		view.SeenAt = f.RampsReadAt
	}
	return view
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
	// Ready says that the source-side condition has been reached. The moment
	// the service recorded that is kept on two clocks: ReadyHeadTime is the
	// block time of the source chain's recorded head at that moment, and
	// ReadyObservedAt is the service's own clock. Both are set whenever Ready
	// is. ReadyWitnessed says that the moment lies between two consecutive
	// recorded positions of the source chain; without it the message was
	// already ready when the service first looked, and both times are upper
	// bounds that may lie far above the true one.
	Ready           bool
	ReadyHeadTime   time.Time
	ReadyObservedAt time.Time
	ReadyWitnessed  bool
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
	// Base is the time the lateness clock started: the block time of the
	// source chain's head when the service recorded the message ready.
	// BaseWitnessed says that the service saw the message become ready
	// (AssessInput.ReadyWitnessed); without it Base is an upper bound only,
	// and the message may have been waiting for longer than the assessment
	// says, never for less. ExecutionDue and StalledAt are Base plus the
	// lane's thresholds. All are zero unless Reason is AssessAssessed.
	Base          time.Time
	BaseWitnessed bool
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
// when the service recorded the message ready; an estimate of that moment is
// never used, because an estimate can lie before the moment itself. Lateness
// is a statement about the destination chain and is made only when the
// service can see that chain: it is indexed, its status is live, its record
// of executions has no hole the service knows of, and the message was sent
// at or after the chain's coverage time.
//
// A message is late when the service has seen the destination chain for the
// whole threshold after the message became ready, and found no execution.
// "Seen for the whole threshold" is measured on two clocks, and both must
// agree: the destination head's block time against the source head's block
// time at the moment of readiness, and the service's own clock at the two
// moments it recorded them. Each clock alone can make a message look late too
// early. A chain's head can stand still while the service's clock runs, so a
// block time taken when the message became ready may be older than that
// moment. The service's clock can be wrong by a constant, which a difference
// of two of its readings cancels, and it can be set forward, which only the
// chains' block times reveal.
//
// When lateness cannot be judged, Reason is the first of these that applies:
// executed, orphaned, send_not_observed, not_ready, destination_not_indexed,
// destination_not_live, destination_incomplete, before_coverage,
// destination_catching_up.
func AssessMessage(in AssessInput) Assessment {
	out := Assessment{Rule: RuleExecutionDelay}

	delayed, stalled := false, false
	dest := in.Destination
	switch {
	case in.State == StateExecuted:
		out.Reason = AssessExecuted
	case in.State == StateOrphaned:
		out.Reason = AssessOrphaned
	case !in.SendObserved:
		out.Reason = AssessSendNotObserved
	case !in.Ready || in.ReadyHeadTime.IsZero() || in.ReadyObservedAt.IsZero():
		out.Reason = AssessNotReady
	case !dest.Indexed:
		out.Reason = AssessDestinationNotIndexed
	case dest.Status != ChainLive || dest.SeenUntil.IsZero() || dest.SeenAt.IsZero():
		out.Reason = AssessDestinationNotLive
	case dest.Incomplete:
		out.Reason = AssessDestinationIncomplete
	case dest.LiveFrom.IsZero() || in.SentAt.Before(dest.LiveFrom):
		out.Reason = AssessBeforeCoverage
	case dest.CoverageFrom.IsZero() || in.SentAt.Before(dest.CoverageFrom):
		out.Reason = AssessDestinationCatchingUp
	default:
		out.Reason = AssessAssessed
		out.Base = in.ReadyHeadTime
		out.BaseWitnessed = in.ReadyWitnessed
		out.ExecutionDue = out.Base.Add(in.Thresholds.DelayedAfter)
		out.StalledAt = out.Base.Add(in.Thresholds.StalledAfter)
		delayed = seenFor(in, in.Thresholds.DelayedAfter)
		stalled = seenFor(in, in.Thresholds.StalledAfter)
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

// seenFor reports whether the service has seen the destination chain for at
// least d after it recorded the message ready, by the chains' block times
// and by its own clock.
func seenFor(in AssessInput, d time.Duration) bool {
	return !in.Destination.SeenUntil.Before(in.ReadyHeadTime.Add(d)) &&
		!in.Destination.SeenAt.Before(in.ReadyObservedAt.Add(d))
}

// manualExecutionEligible says that a message waits for someone to execute
// it by hand, by the destination contract's own rules. A failed message does
// in both families: a 1.6 OffRamp lets anyone execute it again, and a 2.0
// OffRamp lets anyone execute at any time, while the default executor does
// not repeat an attempt of its own that failed. In 1.6 a committed message
// that nobody executed becomes open to anyone once the OffRamp's threshold
// has passed since the commit, measured, as the contract measures it, on the
// destination chain's clock.
func manualExecutionEligible(in AssessInput) bool {
	if in.State == StateFailed {
		return true
	}
	if in.Version != Version16 || in.State != StateCommitted {
		return false
	}
	if !in.ManualExecutionThresholdKnown || in.CommittedAt.IsZero() || in.Destination.SeenUntil.IsZero() {
		return false
	}
	return in.Destination.SeenUntil.Sub(in.CommittedAt) > in.ManualExecutionThreshold
}
