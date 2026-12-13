package core

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Provenance says how the service knows a fact. It is attached to every
// lifecycle state, timeline entry and incident, and it is never upgraded:
// a fact derived by a rule stays "inferred" however confident the rule is.
type Provenance string

const (
	// Observed facts are backed by on-chain evidence that the service read
	// itself (a log, a block header, the result of a contract call).
	Observed Provenance = "observed"
	// Inferred facts are derived from observed facts by a documented rule.
	Inferred Provenance = "inferred"
)

// DataSource says where chain data came from. The API and the dashboard label
// every chain-derived fact with it.
type DataSource string

const (
	// DataLive is a public blockchain network.
	DataLive DataSource = "live"
	// DataSimulated is a local development chain or synthetic data.
	DataSimulated DataSource = "simulated"
)

// Severity ranks incidents.
type Severity string

const (
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityCritical Severity = "critical"
)

// IncidentKind names a class of operational problem. The values are part of
// the API contract, and no kind exists that is not listed here.
type IncidentKind string

// Kinds the indexer opens itself, in the transaction that establishes the
// fact.
const (
	// IncidentAllProvidersDown: no provider of a chain could be pinned.
	IncidentAllProvidersDown IncidentKind = "all_providers_down"
	// IncidentChainHalted: a range kept failing and a stream halted. The live
	// stream's incident has the chain as its key. A backfill stream's has the
	// chain followed by "/" and the stream's name, and is a warning.
	IncidentChainHalted IncidentKind = "chain_halted"
	// IncidentReorgBeyondFinality: a block recorded as final was replaced.
	IncidentReorgBeyondFinality IncidentKind = "reorg_beyond_finality"
	// IncidentReconciliationMismatch: a final range, read again, differed
	// from what was stored.
	IncidentReconciliationMismatch IncidentKind = "reconciliation_mismatch"
	// IncidentUnsupportedContract: contract discovery found a ramp of a
	// version that is not indexed.
	IncidentUnsupportedContract IncidentKind = "unsupported_contract"
	// IncidentDecodeFailures: logs of indexed contracts are quarantined
	// because they do not decode.
	IncidentDecodeFailures IncidentKind = "decode_failures"
)

// Kinds owned by the alert evaluator: each is the result of a rule that is
// evaluated periodically, and only the evaluator opens and resolves them.
const (
	// IncidentMessagesDelayed: messages of a lane are overdue.
	IncidentMessagesDelayed IncidentKind = "messages_delayed"
	// IncidentExecutionsFailed: messages of a lane failed to execute and have
	// not been retried successfully.
	IncidentExecutionsFailed IncidentKind = "executions_failed"
	// IncidentCommitUnexecuted: committed sequence numbers have no execution
	// attempt (CCIP 1.6).
	IncidentCommitUnexecuted IncidentKind = "commit_unexecuted"
	// IncidentFinalityStalled: a chain's finalized block has stopped
	// following its head.
	IncidentFinalityStalled IncidentKind = "finality_stalled"
	// IncidentHeadStalled: a chain's head has stopped advancing.
	IncidentHeadStalled IncidentKind = "head_stalled"
	// IncidentLaneCursed: a lane, or a whole chain, is cursed.
	IncidentLaneCursed IncidentKind = "lane_cursed"
	// IncidentLaneDisabled: a lane is disabled in its contracts.
	IncidentLaneDisabled IncidentKind = "lane_disabled"
)

// IncidentKinds lists every kind: the indexer's first, then the evaluator's.
func IncidentKinds() []IncidentKind {
	return []IncidentKind{
		IncidentAllProvidersDown, IncidentChainHalted, IncidentReorgBeyondFinality,
		IncidentReconciliationMismatch, IncidentUnsupportedContract, IncidentDecodeFailures,
		IncidentMessagesDelayed, IncidentExecutionsFailed, IncidentCommitUnexecuted,
		IncidentFinalityStalled, IncidentHeadStalled, IncidentLaneCursed, IncidentLaneDisabled,
	}
}

// EvaluatorOwned reports whether incidents of the kind are opened and
// resolved by the alert evaluator and by nothing else.
func (k IncidentKind) EvaluatorOwned() bool {
	switch k {
	case IncidentMessagesDelayed, IncidentExecutionsFailed, IncidentCommitUnexecuted,
		IncidentFinalityStalled, IncidentHeadStalled, IncidentLaneCursed, IncidentLaneDisabled:
		return true
	case IncidentAllProvidersDown, IncidentChainHalted, IncidentReorgBeyondFinality,
		IncidentReconciliationMismatch, IncidentUnsupportedContract, IncidentDecodeFailures:
		return false
	}
	return false
}

// OutboxTopicIncident is the outbox topic on which incident transitions are
// announced. The key of a message is "<incident id>/opened",
// "<incident id>/resolved" or "<incident id>/escalated/<severity>/<t>", where
// t is the time of the escalation in Unix milliseconds: a severity can fall
// and rise again, and each rise is a transition of its own.
const OutboxTopicIncident = "incident"

// IncidentTransition names what happened to an incident.
type IncidentTransition string

const (
	IncidentOpened   IncidentTransition = "opened"
	IncidentResolved IncidentTransition = "resolved"
	// IncidentEscalated: a refresh raised the severity of an open incident.
	IncidentEscalated IncidentTransition = "escalated"
)

// IncidentEvent is the payload of an incident outbox message. It names the
// incident and the transition; the consumer reads the incident itself, so
// what it delivers is current.
type IncidentEvent struct {
	IncidentID int64              `json:"incidentId"`
	Transition IncidentTransition `json:"transition"`
	// Severity is the incident's severity when the transition happened.
	Severity Severity `json:"severity"`
}

// IncidentResolution says why an incident was closed.
type IncidentResolution string

const (
	// ResolutionCleared: the condition no longer holds.
	ResolutionCleared IncidentResolution = "cleared"
	// ResolutionExpired: the condition still held when its evidence grew
	// older than the rule's lookback and stopped being counted. Nothing was
	// fixed.
	ResolutionExpired IncidentResolution = "expired"
)

// Evidence is one labelled fact supporting an incident or an inference.
type Evidence struct {
	Label string `json:"label"`
	Value string `json:"value"`
	Href  string `json:"href,omitempty"`
}

// Incident describes a problem to open or refresh.
type Incident struct {
	Kind IncidentKind
	// Key distinguishes incidents of the same kind: a chain id, a lane id
	// ("<source selector>-<destination selector>"), "chain:<selector>", or a
	// chain id followed by "/" and a stream's name (a halted backfill stream).
	// At most one incident is open per (Kind, Key).
	Key        string
	Severity   Severity
	Title      string
	Summary    string
	Provenance Provenance
	DataSource DataSource
	ChainID    ChainID // zero when not chain-specific
	LaneID     string  // empty when not lane-specific
	MessageID  *Hash   // nil when not message-specific
	Evidence   []Evidence
	At         time.Time
}

// IncidentStore opens and resolves incidents. Both methods run inside the
// caller's transaction, so an incident opens if and only if the change that
// caused it commits, and both enqueue an outbox message on a state change so
// that alert delivery follows from the same transaction.
type IncidentStore interface {
	// Open opens an incident, or refreshes the incident already open for the
	// same (Kind, Key): a refresh replaces its severity, title, summary and
	// evidence, and announces an escalation when the severity rose. It
	// reports whether a new incident was opened.
	Open(ctx context.Context, tx pgx.Tx, incident Incident) (id int64, opened bool, err error)
	// Resolve closes the open incident for (kind, key), if there is one,
	// records why, and reports whether it did.
	Resolve(ctx context.Context, tx pgx.Tx, kind IncidentKind, key string,
		resolution IncidentResolution, at time.Time) (bool, error)
}
