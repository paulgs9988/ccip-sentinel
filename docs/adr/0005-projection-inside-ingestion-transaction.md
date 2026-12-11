# 0005. Derived state is written in the ingestion transaction
Status: Accepted · Date: 2026-12-10

## Context

Raw logs are only useful once they are turned into derived state: the lifecycle of each cross-chain message, its
latency, the incidents it causes (`docs/spec/ARCHITECTURE.md` §1, §10; bare section numbers below refer to that file).
Reading from a chain is at least once by necessity: a crash between reading and recording can only be recovered by
reading again (§18 "At-least-once delivery"). Reorganisations make derived state reversible: a fact derived from a log
must disappear when the log's block is orphaned, and reappear if the block becomes canonical again (§7.4). Some facts
depend not on a log but on how far the chain has come: that a block is final, or past the safe block.

The question is where the projection runs relative to the transaction that stores raw logs and advances the cursor.
Every option other than "in the same transaction" introduces a second cursor and a second place where a crash can leave
the two sides disagreeing.

## Decision

`core.LogSink` (`internal/core/ingest.go`) is the boundary between the indexing foundation and everything that
understands CCIP (§10). It has one method, `Project(tx, change)`, and the ingestion engine calls it exactly once in
every transaction that changes what is known about a chain, inside that transaction. A `core.Change` has three parts.
Any of them can be absent, and they take effect in this order:

- `Reverted`: the blocks whose logs were just marked non-canonical (§7.4 step 4, §8 step 6);
- `Batch`: every canonical log of the range just stored, new or already stored (§7.3 step 6);
- `Advance`: the position just recorded, with the head, safe and finalized blocks, the finalized block recorded before
  and the time the previous position was recorded (`core.ChainAdvance`). Anything derived from the head or safe block
  must be undone when that block is reverted.

The write transaction's order is fixed and is the lock order: fence check, cursor `FOR UPDATE`, block window append,
log insert, position, `Project`, prune, cursor advance, commit (§7.3). When there is nothing to read the engine still
records the position, and calls `Project` with the position alone, at most once per poll. Raw logs, cursor, block
window and derived state commit together or not at all.

The call is single because of what the projector has to lock. A message has events on two chains, so the rows that
summarise messages are written by the transactions of both chains' engines. Each transaction must lock all of the
summaries it touches in one sorted pass, or two engines can deadlock; that requires seeing everything the transaction
changes at once.

The sink's obligations are stated on the interface: idempotent; order-insensitive across chains (derived state is a
function of the set of canonical logs, not of arrival order); reversible; no commit or rollback, and no side effect
that outlives a rollback. Side effects go through the outbox (ADR 0007). `core.NopSink` runs the engine without a
projection.

Failures (§7.3). Every failed cycle is retried with capped, jittered backoff. `KindTransient`, `KindRateLimited` and
`KindCanceled` (via `store.Classify` for the database) do not count against the range; if they persist the chain is
`degraded`. Every other failure counts, including `KindUnknown`, and so does one transient database error: a statement
cancelled for exceeding `coord.TxStatementTimeout` (`store.IsStatementTimeout`) means the range is too much work for
one transaction, so the span is halved (ADR 0012); otherwise it would retry for ever in `degraded`. After
`PoisonAttempts` (5) counted failures in a row the stream halts with `range_failed` and retries every
`HaltedRetryInterval` (5 min), resuming on the first success (§7.7, ADR 0013). No range is ever skipped.

## Alternatives considered

**Asynchronous projection from a queue.** Ingestion publishes logs; a projector consumes them. The projector needs its
own durable position, its own handling of reorganisations (a revert must reach it in order relative to the applies it
undoes), and its own deduplication. A crash between the two commits leaves raw logs and derived state disagreeing, and
that has to be detected and repaired by yet another mechanism. With an external queue it also adds a second stateful
system (ADR 0001).

**Asynchronous projection by polling `raw_logs`.** No external system, but the same structural problem: a projector
cursor over `raw_logs` must be ordered (ingestion order is not block order across backfill and live streams), must see
the canonical flag change on rollback and restoration, and must survive a crash independently. It is a second ingestion
engine whose input is a table instead of a chain.

**Deduplication table in front of the projector.** It turns at-least-once into exactly-once only if it commits with the
projection, which again means one transaction; and it still does not handle reverts.

**One callback per step (apply, revert, advanced), in the same transaction.** This was the first shape of the
interface. It has the same atomicity, but a repair transaction reverts blocks and applies logs, and a live transaction
applies logs and then advances the position, so the projector would lock shared rows two or three times per
transaction, in an order it cannot make consistent across the callbacks. Replaced by the single call on 2026-12-11,
before any projector was built against it.

## Consequences

Better:

- At-least-once reading becomes exactly-once state with no deduplication table (§7.3, §11 rows 1 and 2).
- Reorganisations are handled once, in the engine. The sink only undoes what it derived from the blocks it is told
  were reverted.
- There is no projection lag to monitor: derived state is exactly as current as the cursor and the recorded position.

Worse:

- Projection latency is inside the ingest path. A slow sink slows the live stream and holds the cursor lock and the
  lease row's share lock for longer, which delays lease renewal (§9.1). Every statement runs under
  `coord.TxStatementTimeout` (10 s), and batch limits keep transactions well under a second in normal operation.
- A sink bug halts ingestion of the chain after `PoisonAttempts`. That is deliberate (a skipped range is silent data
  loss), but it makes the protocol packages part of the indexer's availability.
- The sink cannot call the network inside the transaction; any extra chain data must be read before it starts.
- Order-insensitivity across chains is a real constraint on the projector: a destination event may be applied before
  the source event of the same message (§11).

Must now be true: the sink is tested for idempotency of every part of a change, for a batch followed by the reversal
of its blocks returning to the prior state, for facts derived from a position being reverted with their block, and for
a repeated position changing nothing, including one with a zero `PreviousFinalized` after an operator rewind (ADR
0013).
