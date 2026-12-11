package core

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
)

// Lease is a time-limited claim on a named piece of work, for example
// "ingest/42161". At most one holder has an unexpired lease for a name.
type Lease struct {
	Name   string
	Holder string
	// Token is the fencing token: it increases every time the lease changes
	// hands. A write is only accepted while the writer's token is still the
	// current one (see LeaseManager.CheckFence).
	Token     int64
	ExpiresAt time.Time
}

// LeaseManager hands out leases with fencing tokens.
//
// A lease alone cannot make a single writer safe. A process can stall (a long
// garbage-collection pause, a frozen VM, a network partition) past its expiry
// without noticing, and then carry on writing after another process took
// over. Expiry gives liveness: work moves to a healthy process. Safety comes
// from the fencing token, which is checked inside the same database
// transaction as the protected write. A stale holder's transaction fails with
// ErrFenced no matter what its clock says.
type LeaseManager interface {
	// Acquire takes the lease if it is free or expired. The returned lease
	// has a token greater than any token issued for the name before.
	// ErrLeaseHeld when another holder has an unexpired lease.
	Acquire(ctx context.Context, name, holder string, ttl time.Duration) (Lease, error)
	// Renew extends a lease the caller still holds. ErrLeaseLost when the
	// name is now held with a different token.
	Renew(ctx context.Context, lease Lease, ttl time.Duration) (Lease, error)
	// Release gives the lease up early. ErrLeaseLost when it was already
	// lost; callers may ignore that.
	Release(ctx context.Context, lease Lease) error
	// CheckFence verifies, inside the caller's transaction, that token is
	// still the current fencing token for name, and holds a lock on the lease
	// row until the transaction ends so that the token cannot change before
	// the protected write commits. ErrFenced when the token is stale; the
	// caller must roll the transaction back.
	CheckFence(ctx context.Context, tx pgx.Tx, name string, token int64) error
}

// OutboxMessage is a side effect waiting to be delivered.
type OutboxMessage struct {
	ID    int64
	Topic string
	// Key identifies the side effect within its topic. Enqueueing the same
	// (Topic, Key) twice stores one message, which makes Enqueue safe to
	// repeat. Consumers use the key to de-duplicate deliveries.
	Key       string
	Payload   json.RawMessage
	CreatedAt time.Time
	Attempts  int // deliveries attempted so far, including the current claim
}

// Outbox is a transactional outbox. A state change and the message announcing
// it are written in one transaction, so a message exists if and only if the
// change committed. Delivery is at least once: a consumer that crashes after
// delivering and before Ack will see the message again, and must be
// idempotent with respect to (Topic, Key).
type Outbox interface {
	// Enqueue stores a message inside the caller's transaction. A second
	// Enqueue with the same topic and key is a no-op.
	Enqueue(ctx context.Context, tx pgx.Tx, topic, key string, payload any) error
	// Claim hands up to limit due messages of a topic to the consumer and
	// hides them from other consumers for the visibility period. Consumers
	// compete without blocking each other.
	Claim(ctx context.Context, consumer, topic string, limit int, visibility time.Duration) ([]OutboxMessage, error)
	// Ack marks messages delivered.
	Ack(ctx context.Context, consumer string, ids ...int64) error
	// Retry makes a claimed message due again at retryAt and records why the
	// delivery failed. The caller chooses the backoff.
	Retry(ctx context.Context, consumer string, id int64, retryAt time.Time, reason string) error
	// Bury marks a message as permanently undeliverable. It stays in the
	// table for inspection and is never claimed again.
	Bury(ctx context.Context, consumer string, id int64, reason string) error
}
