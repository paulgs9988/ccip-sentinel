# 0019. The event stream carries hints, over LISTEN and NOTIFY
Status: Accepted · Date: 2026-12-11

## Context

The dashboard shows messages, lanes, chains and incidents that change while it is open (`docs/spec/ARCHITECTURE.md`
§28.6; bare section numbers below refer to that file). It should learn of a change in seconds, without every open page
polling every list. Changes are made by many writers: chain engines in several processes, the registry, the incident
store, triggers on the foundation tables. The API processes that serve clients are stateless and may be several
(§4, ADR 0011). PostgreSQL is the only stateful dependency (ADR 0001), and the REST operations already serve every
object consistently from it (ADR 0018).

## Decision

`GET /api/v1/stream` is a Server-Sent Events stream of **hints**: it says that something changed and which object,
never what the new value is. The client fetches the object over REST. REST is the truth (§28.6).

- The transaction that changes a row calls `pg_notify` on `sentinel_events` with a small `core.Hint`
  (`internal/core/hint.go`). Triggers do it for the foundation tables, so their owners know nothing of the stream;
  the projector does it for summaries, one notification per lane and transaction, with a count and at most 20 ids
  (§22.4 step 8).
- PostgreSQL delivers a notification if and only if its transaction commits, and folds identical payloads of one
  transaction into one.
- Each API process holds one listening connection, coalesces hints for the same object within `api.StreamCoalesce`,
  and fans them out to its clients by topic.
- `resync` is the first event of every stream and is sent again whenever hints may have been lost: the listening
  connection was re-established, or a client's buffer of 256 events overflowed. There is no replay.

## Alternatives considered

**Put the changed object in the event.** Saves the client a request. But a payload written by the transaction is a
second serialisation of every object, kept in step with the REST one by hand, and a stream that coalesces or drops
events would then deliver stale or partial data with no way for the client to tell. A NOTIFY payload must also be
shorter than 8,000 bytes in the default configuration (PostgreSQL documentation of `NOTIFY`), which a message with its
timeline and events can exceed; a hint of a topic and an id cannot.

**The outbox.** It is durable and already transactional (ADR 0007). It is a work queue: each message is claimed by
one consumer, acknowledged and deleted after its retention. A change seen by the dashboard must reach every API process
and every client, which would mean one row per process per change, consumers that come and go, and rows to clean up
for consumers that went away. The durability buys nothing: a lost hint costs freshness, and `resync` recovers it.

**Poll for changes.** Each API process asks every few seconds what changed since a time or a sequence. The interval
trades latency against load: short enough to feel live, it is a constant query per process per table at all hours,
and "changed since" needs an indexed change marker on every table a client can see. The dashboard does refresh on a
timer as a backstop (§28.6), and that timer can be slow because the hints carry the fast path.

**A message broker.** Fan-out is what brokers do. It would be a second stateful system, and a publish from outside
the database cannot be tied to the commit of the transaction that made the change; ADR 0001 and §18 ("Left out on
purpose") rule it out at this scale.

**WebSockets instead of Server-Sent Events.** Nothing flows from the client to the server on this channel; topics are
chosen in the request. SSE is plain HTTP, passes through proxies that already carry the API, and reconnects by itself
in browsers. WebSockets would add an upgrade, a framing protocol and a library for a direction that is never used.

## Consequences

Better:

- The stream cannot show stale or partial data; at worst a client refetches something that has not changed.
- A notification exists only for a committed change, with no extra table and no cleanup.
- The writers of the foundation tables are unaware of the stream; adding a topic is a trigger and an API change.

Worse, and recorded here as limits (§28.6 points to this record):

- **Commits of notifying transactions are serialised.** PostgreSQL takes a global lock to append to the notification
  queue at commit, so transactions that notify commit one at a time. Here almost every ingestion transaction
  notifies: one that stores a range moves its cursor, one that records a new head changes `chain_state`, and the
  triggers on both send hints (`db/migrations/0002_protocol.sql`). The commits of all chain engines therefore pass
  through that lock.
  The service commits a few transactions per chain per second, so the cost is expected to be small. It has not been
  measured in isolation; the benchmark (§33) runs with the triggers in place, so its figures include it.
- **Notifications are lost when nobody listens.** Delivery is to sessions listening at the moment of commit. A process
  whose listening connection drops misses everything until it reconnects, which is why reconnection sends `resync` to
  every client.
- **The listening connection must stay out of transactions.** The notification queue is trimmed only up to the oldest
  position some listener has not consumed, and a listener inside a long transaction does not consume. A listener that
  idles in a transaction lets the queue grow until notifying transactions fail. The listening connection does nothing
  but listen.
- A connection pooler in transaction mode cannot carry the listening connection; it needs a direct session.
- Clients see `resync` after every reconnect of their API process and must be able to refetch everything they show.
