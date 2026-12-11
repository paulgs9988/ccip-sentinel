# 0007. Transactional outbox for alert delivery
Status: Accepted · Date: 2026-12-10

## Context

An alert notification (an outgoing webhook) must follow an incident transition: sent if the incident opened or
resolved, not sent if it did not (`docs/spec/ARCHITECTURE.md` §9.2, §9.3, §18; bare section numbers below refer to that
file). Incidents are opened inside the transactions that discover them: the write transaction, rollback, halts,
reconciliation repair, detectors (§7.3, §7.4, §8). The alert target is an external HTTP endpoint and cannot take part
in a PostgreSQL transaction.

Exactly-once delivery to an external system is not achievable (§18, "Left out on purpose"). The choice is between
at-least-once and at-most-once, and how to make the chosen one safe for the receiver.

## Decision

`core.Outbox` (`internal/core/coord.go`), table `outbox` (`db/migrations/0001_foundation.sql`).

- **Enqueue in the causing transaction.** `IncidentStore.Open` and `Resolve` run in the caller's transaction and
  enqueue a message when the incident changes state (§9.3). A message exists if and only if the change committed.
- **Idempotency key.** Each message carries `(topic, key)`, unique in the table, so a repeated `Enqueue` is a no-op.
  Consumers treat it as an idempotency key; outgoing webhooks send it as a header (§9.2).
- **Claims without blocking.** `Claim` selects due rows with `FOR UPDATE SKIP LOCKED` and hides them for
  `coord.OutboxVisibility` (60 s). Delivery workers need no lease (§4).
- **Claim ownership.** A worker owns a message from its claim until another worker claims it, which can happen only
  after the visibility period. `Retry` and `Bury` from a worker that no longer owns the message change nothing and
  return `ErrClaimLost`; `Ack` skips such a message and returns how many it marked. A late call from the last claimant
  is still accepted while nobody has re-claimed (§9.2, `core.Outbox` comment).
- **Delivery timeout.** A worker abandons a delivery after `coord.DeliveryTimeout` (20 s), which may be at most half
  the visibility period, so one message is not in flight twice.
- **At least once.** A worker that crashes after delivering and before `Ack` leaves the row to be claimed again when
  the period ends.
- **Retry and bury.** A failed delivery is rescheduled at a time the worker chooses (exponential backoff with jitter).
  After `coord.OutboxMaxAttempts` (10) it is buried: kept with its last error, never claimed again, counted in
  `sentinel_outbox_buried_total` (§16).
- **Retention.** Delivered messages are deleted after `maintenance.OutboxRetention` (7 days); buried ones are kept
  (§9.4).

Notification (for example LISTEN/NOTIFY) may wake delivery workers early; it is a hint only (ADR 0001).

## Alternatives considered

**Send the webhook inside the transaction.** If the transaction later rolls back (a serialisation failure, a fenced
write, a crash before commit) the receiver has an alert for an incident that does not exist: a phantom. The transaction
also holds its locks for the duration of an HTTP call to a system the service does not control.

**Send right after commit.** A crash between commit and send loses the alert; nothing records that it was owed. Adding
a "sent" flag to the incident to detect this is the outbox, built ad hoc per table.

**LISTEN/NOTIFY as the delivery mechanism.** A notification reaches only sessions listening at that moment. A listener
that is down, reconnecting, or behind a transaction-mode pooler misses it, and nothing redelivers it. It is not durable.

**An external message broker.** Durable, but it cannot share the incident's transaction; making the enqueue reliable
would need an outbox in front of it anyway (ADR 0001).

## Consequences

Better:

- No lost alerts and no phantom alerts relative to committed incidents.
- A worker that stalls past its claim cannot acknowledge, reschedule or bury a message another worker now owns.
- Delivery scales by adding workers; a slow receiver delays only its own messages, and buried messages stay visible.

Worse:

- Receivers see duplicates (after a worker crash, a failover that loses commits (§11), or an ack that arrives after a
  re-claim) and must de-duplicate on `(topic, key)`. This is stated in the API contract, not hidden.
- Alerts are delayed by at least one claim cycle after commit, and by up to `OutboxVisibility` after a worker crash.
- Per-incident ordering is not guaranteed: an "opened" and a "resolved" message are separate rows and can be delivered
  out of order when the first is retried. Receivers must use the payload's timestamps.
- A receiver that regularly needs more than `DeliveryTimeout` will never be delivered to; such messages are buried after
  `OutboxMaxAttempts`.
