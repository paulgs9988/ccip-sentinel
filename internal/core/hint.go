package core

// NotifyChannel is the PostgreSQL notification channel on which the
// transactions that change something a client may be looking at announce it.
// A notification is delivered if and only if its transaction commits.
const NotifyChannel = "sentinel_events"

// HintTopic names what a Hint is about.
type HintTopic string

const (
	// HintChain: the position or status of a chain changed.
	HintChain HintTopic = "chain"
	// HintProvider: provider statuses of a chain were written.
	HintProvider HintTopic = "provider"
	// HintSync: an ingestion cursor of a chain moved.
	HintSync HintTopic = "sync"
	// HintReorg: a reorganisation was recorded.
	HintReorg HintTopic = "reorg"
	// HintIncident: an incident opened, changed or resolved.
	HintIncident HintTopic = "incident"
	// HintLane: the status of a lane's contracts changed.
	HintLane HintTopic = "lane"
	// HintMessages: message summaries of a lane changed.
	HintMessages HintTopic = "messages"
)

// HintMaxMessageIDs is the most message ids one Hint lists. A transaction
// that changes more summaries of a lane says how many and lists the first.
const HintMaxMessageIDs = 20

// Hint is the payload of one notification on NotifyChannel, as JSON. It says
// that something changed and which object, never what the new value is: a
// reader fetches the object. Database triggers write the hints for the tables
// of the foundation, and the message projector writes HintMessages.
//
// Which fields are set depends on the topic: ChainID for chain, provider,
// sync, reorg and lane; ID for reorg and incident; Role and Remote for lane;
// Source, Dest, Count and IDs for messages.
type Hint struct {
	Topic   HintTopic `json:"topic"`
	ChainID ChainID   `json:"chainId,omitempty"`
	ID      int64     `json:"id,omitempty"`
	// Role is "onramp" or "offramp", and Remote the selector of the lane's
	// other chain, in decimal.
	Role   string `json:"role,omitempty"`
	Remote string `json:"remote,omitempty"`
	// Source and Dest are the selectors of a lane, in decimal.
	Source string `json:"source,omitempty"`
	Dest   string `json:"dest,omitempty"`
	// Count is the number of summaries that changed, and IDs lists at most
	// HintMaxMessageIDs of them as 0x-prefixed hex.
	Count int      `json:"count,omitempty"`
	IDs   []string `json:"ids,omitempty"`
}
