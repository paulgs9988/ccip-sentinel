# 0012. Bounded workers and back-pressure without queues
Status: Accepted · Date: 2026-12-10

## Context

The scarce resources are the request budgets of public RPC endpoints and one PostgreSQL primary
(`docs/spec/ARCHITECTURE.md` §18 "Bounded parallelism"; bare section numbers below refer to that file). Ingestion has
plenty of potential parallelism: several chains, a live stream and any number of backfill streams per chain (§7.1),
each made of independent range reads. Unbounded parallelism against these resources produces rate-limit errors, longer
transactions and memory growth, and a slow provider or database must slow readers down rather than grow a queue (§18
"Back-pressure").

Endpoints also differ widely in what one request may ask for. The probe found `eth_getLogs` range caps of 50, 100 and
200 blocks on some endpoints while others served 10,000 or 50,000 (`docs/research/official-docs.md` §7), and block
times that differ by about 60× between chains (same section, notes), so a fixed span is wrong somewhere.

Two properties of the write path constrain the design. The live stream's cursor must advance in block order, because
`next_block` must equal `from` in the write transaction (§7.3 step 2). And all work held in memory and not yet
committed is lost on a crash and must be re-read (§7.3).

## Decision

Nothing in the engine queues without bound; every stage waits for the one after it (§7.6):

- **Sequential live stream.** One per chain. It does not fetch the next range until the previous one is committed
  (§7.2, §7.6).
- **Fixed backfill pool.** Backfill segments (`ingest.BackfillSegment`, 100,000 blocks) are processed by
  `ingest.BackfillWorkers` (default 2) workers per chain, each sequential. Extra segments wait as rows in
  `ingest_cursors`, not in memory.
- **Provider pool as limiter.** All readers share the provider pool, whose token buckets and per-provider concurrency
  limits (`rpc.RatePerSecond` 10, `rpc.Burst` 20, `rpc.MaxConcurrency` 4) make callers wait for capacity instead of
  failing (§5.2, ADR 0008).
- **Database pool as limiter.** All writers share the database pool, whose size bounds concurrent transactions (§7.6).
- **Adaptive range span.** Starts at `ingest.InitialSpan` (2,000 blocks). When the provider refuses the span as such
  (`KindRangeTooLarge`) it returns to the last span that succeeded, or to half when none has. When the range holds too
  much (`KindResponseTooLarge`, more than `ingest.MaxLogsPerBatch` (5,000) logs, or a write-transaction statement
  timeout, ADR 0005) it is halved. After each success it grows by one eighth, at least one block, up to
  `ingest.MaxSpan` (10,000); for `ingest.SpanMemory` (10 min) after a failure it does not grow past the last span that
  succeeded before it. The span belongs to the stream, not to a provider: after a failover it finds its level again
  within a few reads. A single block refused as too large is the provider's problem when it is a range limit
  (reclassified `KindUnsupported`, ADR 0008) and counts against the range when it is a response limit (§7.3, §7.6).

Worked example against an unstated 100-block cap: before any success the span halves 2,000 → 62 in five refused
requests (none after the first when the message states the limit, which the pool learns, §5.2). It then grows 62, 69,
77, 86, 96; 108 is refused, the span returns to 96 and stays there for ten minutes, then tries 108 once more.

## Alternatives considered

**A fetch stage and a write stage joined by a channel.** Fetchers read ranges ahead; a writer commits them in order.
This gives more throughput per chain, because RPC latency overlaps database latency. It lost because:

- ranges fetched but not committed are in-flight work that a crash loses and that a reorganisation invalidates; on
  rollback the writer must drain and discard the channel, and fetchers must restart from the new cursor;
- the writer must reorder results that arrive out of order, holding later ranges until earlier ones arrive, which is
  an unbounded buffer unless the channel is bounded, at which point it is this design with more moving parts;
- the live stream's throughput need is set by the chain's head, which one sequential reader with a large span already
  keeps up with; the place where throughput matters, history, already gets parallelism from backfill workers over
  independent segments.

**One goroutine per range, unbounded.** Maximal parallelism until the first 429, after which every goroutine retries
at once.

**A fixed, conservative span for all providers.** Wastes requests on endpoints that serve 10,000 blocks, and is still
too large for one capped at 50.

## Consequences

Better:

- Memory use per chain is bounded by one live range plus `BackfillWorkers` ranges.
- A slow provider or database slows readers instead of failing them, and the effect is visible in
  `sentinel_rpc_rate_limit_wait_seconds` and the database pool gauges (§16).
- Commits on the live stream are in order by construction.

Worse:

- Live throughput per chain is one range per round trip (fetch, then write). On a fast chain after a long outage the
  live stream catches up only as fast as that loop, unless the backlog is far enough behind finality to be split into
  backfill segments (§7.1).
- Backfill and live streams of one chain share the same provider budget; a large backfill slows the live stream's
  reads. Priority between them is not specified.
- Against a limit the provider does not state, the stream settles just under it after one refused request and then
  probes upward once per `SpanMemory` at one refused request; it may sit up to an eighth below the real limit.
- A single block with more matching logs than the provider will return cannot be read from that provider at all; it
  halts the stream with `range_failed` until another provider can serve it.
