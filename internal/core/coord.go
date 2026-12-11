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
	Name string
	// Holder identifies one run of one process. It must be unique per process
	// start (a random value, not a host name), because the fence check
	// compares it together with the token.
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
	// ErrLeaseHeld when the lease is unexpired, whoever holds it, the caller
	// included. Finding a lease held does not wait for a row lock.
	Acquire(ctx context.Context, name, holder string, ttl time.Duration) (Lease, error)
	// Renew extends a lease the caller still holds. ErrLeaseLost when the
	// name is now held with a different token or holder, and also when the
	// lease has already expired by the caller's clock: a lease that ran out
	// is lost whether or not anyone took it. The whole call is bounded by the
	// time the lease has left; past that it fails and the lease counts as not
	// renewed.
	Renew(ctx context.Context, lease Lease, ttl time.Duration) (Lease, error)
	// Release gives the lease up early. ErrLeaseLost when it was already
	// lost; callers may ignore that.
	Release(ctx context.Context, lease Lease) error
	// CheckFence verifies, inside the caller's transaction, that the lease
	// row still carries this lease's token and holder, and holds a lock on
	// the row until the transaction ends so that neither can change before
	// the protected write commits. ErrFenced otherwise; the caller must roll
	// the transaction back. Expiry is deliberately not part of the check: a
	// holder whose lease has run out but has not been taken over is still the
	// only writer.
	//
	// CheckFence also limits the transaction it is called in: before reading
	// the row it sets statement_timeout and
	// idle_in_transaction_session_timeout for the rest of the transaction, so
	// that neither a slow statement nor a client that stops between two
	// statements can hold the row lock, and with it a takeover, for long.
	//
	// The holder is compared as well as the token because the token alone is
	// only unique while the database keeps every commit. After a failover
	// that loses recent commits a token can be issued a second time.
	CheckFence(ctx context.Context, tx pgx.Tx, lease Lease) error
	// Revoke takes the lease away from whoever holds it, inside the caller's
	// transaction: the token is incremented and the lease expires. The
	// holder's next CheckFence or Renew fails, so everything it has in memory
	// is discarded before it can write. For operator commands that change
	// protected state from outside the holder. A name that was never leased
	// is not an error.
	Revoke(ctx context.Context, tx pgx.Tx, name string, at time.Time) error
}

// LeaseRunner runs a function for as long as this process holds a lease. It
// is the one place where the acquire, renew and give-up logic lives, so that
// every leased role (the ingestion of a chain, the alert evaluator, the
// retention job) behaves the same way when a lease is lost.
type LeaseRunner interface {
	// Run waits until the named lease can be acquired, then calls fn with the
	// lease and a context that ends as soon as the lease is known to be lost,
	// or could not be renewed before the holder's own clock reached its
	// expiry. The lease is renewed in the background while fn runs and is
	// released when fn returns.
	//
	// If fn returns while the lease is still held, with nil or with an error
	// other than ErrFenced and ErrLeaseLost, Run returns that result.
	// Otherwise (the lease was lost, or fn reported ErrFenced or
	// ErrLeaseLost) Run starts over: it waits one standby interval, acquires
	// the lease again with a new token and calls fn again. When ctx ends, Run
	// waits for fn to return and returns ctx.Err().
	//
	// The expiry is watched independently of the renewal: a renewal that
	// does not return never delays the end of fn's context.
	Run(ctx context.Context, name string, fn func(ctx context.Context, lease Lease) error) error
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
//
// A consumer holds the claim on a message from Claim until another consumer
// claims it, which can happen once the visibility period has ended. Until
// then a late Ack, Retry or Bury from the last claimant is still accepted. A
// consumer must give up on a delivery well before its claim can expire (a
// delivery timeout of at most half the visibility period), or the same
// message can be in flight twice.
//
// A consumer name identifies one worker of one process run. Two claims made
// under the same name cannot be told apart, so a worker must never Ack, Retry
// or Bury a delivery it has given up.
type Outbox interface {
	// Enqueue stores a message inside the caller's transaction. A second
	// Enqueue with the same topic and key is a no-op.
	Enqueue(ctx context.Context, tx pgx.Tx, topic, key string, payload any) error
	// Claim hands up to limit due messages of a topic to the consumer and
	// hides them from other consumers for the visibility period. Consumers
	// compete without blocking each other.
	Claim(ctx context.Context, consumer, topic string, limit int, visibility time.Duration) ([]OutboxMessage, error)
	// Ack marks messages delivered and returns how many it marked. A message
	// the consumer no longer holds the claim on is left alone: the consumer
	// that holds it now will deliver it again and acknowledge it.
	Ack(ctx context.Context, consumer string, ids ...int64) (int, error)
	// Retry makes a claimed message due again at retryAt and records why the
	// delivery failed. The caller chooses the backoff. ErrClaimLost when the
	// consumer no longer holds the claim; nothing is changed.
	Retry(ctx context.Context, consumer string, id int64, retryAt time.Time, reason string) error
	// Bury marks a message as permanently undeliverable. It stays in the
	// table for inspection and is never claimed again. ErrClaimLost when the
	// consumer no longer holds the claim; nothing is changed.
	Bury(ctx context.Context, consumer string, id int64, reason string) error
}
