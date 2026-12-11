# CCIP Sentinel architecture

This document is the contract the code is built against. Together with `internal/core/` (types and interfaces),
`db/migrations/` (schema) and `api/openapi.yaml` (HTTP API) it defines service boundaries, data flow and behaviour under
failure. Where this document and the code disagree, that is a defect in one of them; neither is "just documentation".

Decisions are recorded with their alternatives in `docs/adr/`. Protocol facts are cited in `docs/research/`.

Contents: [1 Scope](#1-scope) · [2 Overview](#2-overview) · [3 Layout](#3-repository-layout) ·
[4 Processes](#4-process-model) · [5 Chain access](#5-chain-access) · [6 Following a chain](#6-following-a-chain) ·
[7 Ingestion](#7-ingestion) · [8 Reconciliation](#8-finality-reconciliation) · [9 Coordination](#9-coordination) ·
[10 Projection seam](#10-projection-seam) · [11 Failure model](#11-failure-model) · [12 Time](#12-time) ·
[13 Storage conventions](#13-storage-conventions) · [14 Test kit](#14-test-kit) · [15 Build](#15-build-and-verification) ·
[16 Metrics](#16-metrics) · [17 Configuration](#17-configuration) · [18 Patterns](#18-patterns-and-where-they-live)

## 1. Scope

CCIP Sentinel observes Chainlink CCIP from the outside. Its only inputs are what any member of the public can read:
event logs, block headers, transactions and view calls served by JSON-RPC endpoints of the chains involved. From these
it reconstructs the lifecycle of each cross-chain message, measures latency, and detects messages that are late, failed
or stuck.

It has no access to CCIP's off-chain components and does not pretend to. Anything it reports is one of two things, and
every API field that could be either says which:

- **observed**: backed by on-chain evidence the service read itself, with the block and log recorded;
- **inferred**: derived from observed facts by a documented rule, with the rule and its inputs recorded.

Observation is read-only. The service never sends a transaction and holds no keys.

## 2. Overview

```mermaid
flowchart LR
  subgraph chains[EVM chains]
    A[JSON-RPC provider A]
    B[JSON-RPC provider B]
  end
  subgraph sentinel[sentinel process]
    pool[rpc: provider pool]
    view[chain: tracker and block window]
    eng[ingest: engine per chain]
    rec[ingest: finality reconciler]
    sink[lifecycle: projector]
    det[alert: detectors and delivery]
    api[api: HTTP and event stream]
  end
  db[(PostgreSQL)]
  ui[web dashboard]
  prom[Prometheus and Grafana]
  A --> pool
  B --> pool
  pool --> view
  pool --> eng
  pool --> rec
  view --> eng
  eng -- one transaction --> db
  sink -. inside that transaction .- eng
  rec -- repairs --> db
  db --> det
  det -- outbox --> db
  db --> api
  api --> ui
  sentinel -- /metrics --> prom
```

One chain engine per chain reads logs and writes them, together with everything derived from them, in a single database
transaction. PostgreSQL is the only stateful dependency: it holds the data, the ingestion cursors, the leases that decide
which process ingests which chain, and the outbox that carries alerts. Everything else can be killed at any instant and
restarted without losing or duplicating state.

## 3. Repository layout

| Path | Contents |
|---|---|
| `cmd/sentinel/` | The single binary. Wiring only: flags, configuration, start and stop. |
| `internal/core/` | The contract: domain types, interfaces between packages, the error taxonomy. Imports only the standard library and pgx types. |
| `internal/store/` | Connection pool, transaction helper, PostgreSQL error classification. `internal/store/migrate` is the migration runner. |
| `internal/rpc/` | JSON-RPC client and the provider pool (section 5). Implements `core.ChainClient`, `core.Pinner`, `core.ProviderReporter`. |
| `internal/chain/` | Finality policy, chain observation, the stored block window (section 6). Implements `core.ChainView`, `core.BlockWindow`, `core.BlockWindowWriter`. Owns tables `blocks`, `chain_state`. |
| `internal/ingest/` | The ingestion engine, the finality reconciler and the resume operation (sections 7 and 8). Owns tables `raw_logs`, `ingest_cursors`, `reorgs`, `reconciliation_runs`. |
| `internal/coord/` | Leases with fencing tokens and the transactional outbox (section 9). Implements `core.LeaseManager`, `core.Outbox`. Owns tables `leases`, `outbox`. |
| `internal/incident/` | Incident store. Implements `core.IncidentStore`. Owns table `incidents`. |
| `internal/maintenance/` | The retention job (9.4). Owns no table; calls the owning packages. |
| `internal/testkit/` | Test support: fake clock, scripted fake chain, per-test database. `internal/testkit/rpcserver` serves the fake chain over JSON-RPC; `internal/testkit/faultproxy` is a TCP proxy that can cut connections. Never imported by non-test code. |
| `internal/ccip/`, `internal/lifecycle/`, `internal/alert/`, `internal/api/` | Protocol decoding, the message lifecycle projector, detection and alert delivery, the HTTP API. Specified in the protocol part of this document. |
| `db/migrations/` | Forward-only SQL migrations, embedded into the binary by `db/embed.go`. |
| `api/openapi.yaml` | The HTTP API. Server and client types are generated from it. |
| `web/` | The dashboard (React, TypeScript). |
| `deploy/` | Compose file, Prometheus and Grafana configuration. |
| `docs/` | This specification, decision records, research notes. |

Dependency direction: `core` imports nothing of ours; every other package may import `core` and `store`; packages at the
same level do not import each other, they meet through `core` interfaces and are connected in `cmd/sentinel`.

Each package takes its configuration as a plain Go struct with a `Validate` method and documented defaults. Mapping the
YAML configuration file onto those structs is the job of `cmd/sentinel` and `internal/config`.

## 4. Process model

There is one binary, `sentinel`, with subcommands: `version`, `migrate up|status`, `run`, `chain inspect` and
`chain resume`. `run`
starts the roles named by `--roles` (default: all): `indexer` (chain engines, reconcilers and the retention job),
`alerts` (detectors and delivery), `api`. `chain inspect` and `chain resume` are the operator commands for a chain that
halted on a finality violation (7.7).

Any number of processes may run at once. The API role is stateless. For the indexer role, a lease per chain decides
which process ingests that chain (section 9); the others stand by and take over when the lease expires. The alert
evaluator is a leased singleton; alert delivery workers compete for outbox rows and need no lease.

## 5. Chain access

`core.ChainClient` is the only way the service reads a chain. Its methods map onto JSON-RPC as follows.

| Method | JSON-RPC | Notes |
|---|---|---|
| `HeaderByNumber`, `HeadersByNumbers` | `eth_getBlockByNumber(n, false)` | Decode only `number`, `hash`, `parentHash`, `timestamp`. A `null` result is `KindNotFound`. |
| `HeaderByTag` | `eth_getBlockByNumber("latest"\|"safe"\|"finalized", false)` | An upstream that rejects the tag is `KindUnsupported`. |
| `Logs` | `eth_getLogs` + `eth_getBlockByNumber(to, false)` | See 5.1. |
| `TransactionByHash` | `eth_getTransactionByHash` | `null`, or a transaction without a block hash, is `KindNotFound`. |
| `Call` | `eth_call` at a block hash (EIP-1898) | Falls back to the block number, anchored, when the upstream cannot parse the object form (5.1). A call that reverts is `core.ErrCallReverted`. |
| (internal) | `eth_chainId` | Checked before a provider is first used and whenever its circuit closes again. |

### 5.1 Anchored range reads

`Logs(filter, from, to)` returns the matching logs and the header of block `to` as the same upstream saw it: the
**anchor**. The reason is a property of `eth_getLogs` that is easy to miss: a node that has not yet seen block `to`
answers with the logs it has and no indication that it stopped early. An indexer that trusts such an answer advances
past blocks it never read. So:

1. Where the upstream accepts JSON-RPC batches, both calls travel in one HTTP request, which a load balancer routes to
   one backend. Where it does not, the header is read from the same upstream immediately after the logs.
2. A `null` anchor is `KindNotFound`: the upstream is behind. The pool may answer from another provider; a pinned client
   returns the error.
3. The client validates what came back: every log lies in `from..to`, matches the filter, has a block hash, no two
   logs share a block hash and log index, no two logs of one block number carry different block hashes, and a log in
   block `to` carries the anchor's hash. Logs are sorted by block number and log index. A violation is
   `KindInconsistent`.

The anchor is not proof against a provider that answers the two halves of one batch from two different forks. Section 6.4
says what covers that case.

`Call` is anchored too. It names the block by hash with `requireCanonical`, so an upstream either evaluates the call at
exactly that block or fails; an answer that the block is unknown or not canonical is `KindNotFound`. An upstream that
cannot parse the object form (an invalid-parameters error that says nothing about the block being unknown) is asked
again by block number, together with the header of that number, read as in point 1. A complaint about the shape of the
parameter is a parse failure even when it names the hash field: "missing field", "unknown field", "cannot unmarshal",
"invalid type", "expected a hex string". A header whose hash is not the requested one is `KindInconsistent`. The client
remembers that an upstream needs the number form only once the number form has succeeded there, so an error that merely
resembles a parse failure cannot switch it for good.

### 5.2 Provider pool

A chain has one or more providers. Each provider has a name, a URL (a secret: it may carry a key in its path), a request
rate and burst, a concurrency limit, a request timeout, a batch size and, optionally, a known `eth_getLogs` range limit.

**Selection.** Providers are ordered by state (usable first), then by observed head, then by latency. A provider whose
head block is older, by block timestamp, than the newest head seen on the chain by more than `MaxHeadLag` is skipped
while another is available. The lag is a duration because block times differ by a factor of sixty between chains, so no
block count suits them all. The two heads were read at different moments, and a head read earlier is expected to be
older by that much: the lag is the difference of the block timestamps minus the difference of the times at which the
two heads were read, and not less than zero. Otherwise a standby provider that is probed every `ProbeInterval` would
look behind merely because it was asked less recently. `Pin` is sticky: it returns the same provider for as long as it
stays usable and current, so that the service follows one view of the chain instead of alternating between two.
`PinOther` returns a different provider for a second opinion (7.4, section 8) without changing what `Pin` returns. Both
return `ErrNoProvider` when nothing qualifies.

**Health probe.** With a sticky pin the standby providers would never be exercised, and a failover would go to a
provider last heard from hours ago. Every `ProbeInterval` the pool therefore reads the head from each provider that has
not served one in that interval. The probe keeps head, latency and availability current and is the trial request of an
open circuit.

**Rate limiting.** A token bucket per provider. A caller waits for a token, bounded by its context; it is not rejected.
A batch takes one token per call it contains, because that is how providers count, and one slot of the concurrency
limit; a batch is never larger than the bucket's burst. This is where back-pressure from a slow or limited provider
reaches the ingestion loops.

A provider that answers with a rate-limit error is **paused**: no request is sent to it until the pause is over. The
pause lasts as long as the provider's `Retry-After` says, capped by `MaxRetryAfter`. Without that value it lasts
`min(MaxBackoff, BaseBackoff * 2^k)`, where `k` counts the rate-limit errors the provider has returned since its last
success, so the first such pause is `2 * BaseBackoff`. A call that finds every candidate paused, and none otherwise
unusable, waits for the shortest pause and tries again, which uses up one attempt; when its attempts are spent it
fails with `KindRateLimited` and the remaining pause as its retry delay, so the caller knows to wait and not to give
up.

**Batches.** Calls that belong together (5.1) and multi-header reads travel as JSON-RPC batches of at most the
provider's `MaxBatch` calls; a larger read is split. A provider that refuses batching as such is switched to single
calls until the process restarts, and its status says so; the calls of the refused batch are sent again singly, once,
as any read in single-call mode is: in order, and the rest are not sent after one fails. The refusal is recorded
against the provider, not against the methods the batch carried: each call that was sent again counts once, with the
outcome of its own request.
A refusal is a reply to a batch that is not an array of answers to the calls sent, has an HTTP status other than 429 or
5xx, and either mentions batches in its error message or carries JSON-RPC error `-32600` or `-32700` with a message
that matches none of the classification table's message patterns. Every other error for a whole batch (a rate limit, a
server error, a range limit) is classified as usual and is the result of each call in the batch; it says nothing about
batching. It is the result of each call, but it is one event: one HTTP request failed. It counts once towards the
circuit, once towards the health of each method the batch carried, and once per such method in the request counter. A
batch of ten headers that meets one HTTP 503 is one fault, not ten. An anchored read (5.1) is narrower still: the
provider objected to the read, not to the header that travelled with it, so the error is classified for the primary
call (`eth_getLogs` or `eth_call`) and counted once, against that method. The anchor request shares the result and is
not counted, or a single refused range would make `eth_getBlockByNumber` look unavailable on a provider that serves
it.

**Retries.** A failed call is retried when its error kind is retryable (`core.ErrorKind.Retryable`), on the next
provider in order when there is one. The delay before attempt *n* is drawn uniformly from
`[0, min(MaxBackoff, BaseBackoff * 2^n)]` (full jitter). A `Retry-After` value adds nothing to it: it is the pause of
the provider that sent it (above), so the next attempt goes to another provider after the ordinary delay, and waits out
the pause only when no other candidate is left. Waiting twenty seconds for a limited provider while a healthy one
stands by would turn one provider's limit into the chain's. Attempts are bounded by `MaxAttempts` and by the context.
`KindRangeTooLarge` and `KindResponseTooLarge` are never retried: the same request would fail again, and only the caller
can ask for less. `KindUnsupported` is not retried on the same provider; a call that is not pinned moves on to the next
provider without a delay. A pinned call has no next provider, so it is retried only where the same provider may answer
differently a moment later: `KindTransient`, `KindRateLimited`, `KindUnknown` and `KindInconsistent`. `KindNotFound`
(the provider is behind), an open circuit and an unavailable method are returned to the caller at once; a few backoffs
would not change them, and the caller is the one who can choose another provider.

**Circuit breaker.** Per provider. Closed: requests flow. After `FailureThreshold` consecutive provider faults it opens:
no requests for `OpenFor`, doubling on each consecutive trip up to `MaxOpenFor`. Then half-open: the next health probe
is let through, preceded by the chain-id check, and nothing else; success closes the circuit, failure opens it again.
Only provider faults count (`KindTransient`, `KindUnknown`, `KindInconsistent`). Errors caused by the request
(`KindInvalidRequest`, `KindRangeTooLarge`, `KindResponseTooLarge`, `KindNotFound`, `KindCanceled`) do not, and neither
do `KindUnsupported`, which is handled per method (below), and `KindRateLimited`, which pauses the provider without
declaring it broken. The run of faults is ended only by an answer: a success, or `KindNotFound`, which is a well-formed
reply. Other errors that are not faults leave the count as it is, so a provider is not kept alive by requests that
were cancelled. A trip is consecutive when the circuit had been closed for less than `MaxOpenFor` since the one before;
a provider that fails again right after each recovery therefore stays out for longer each time.
`Pinner.Distrust` opens the circuit directly, whether or not the client it names has been released.

**Providers that cannot serve a request.** Three behaviours seen on public endpoints
(`docs/research/official-docs.md`, section 7) are neither a rate limit nor a range limit, and treating them as either
stalls ingestion: an endpoint that rejects `eth_getLogs` whatever the range, one that answers every `eth_getLogs` with
HTTP 429 while serving other methods normally, and one that refuses blocks older than some depth without a paid plan.
In each the provider works but will not do this one thing, however often it is asked. The circuit breaker does not see
them, because the provider's other answers keep resetting its count. They are handled per method:

- The pool counts consecutive failures per provider and method. After `MethodFailureThreshold` in a row, of any kind
  that is the provider's doing (including `KindRateLimited`), the method is **unavailable** on that provider for
  `MethodCooldown`, doubling on each repeat up to `MaxMethodCooldown`, and calls to it there fail at once with
  `KindUnsupported`.
- A range limit reported for a read of a single block cannot be a range limit. It is reclassified as `KindUnsupported`
  and makes `eth_getLogs` unavailable on that provider immediately.
- HTTP 401 and 403, and messages that ask for a key, a token or a paid plan, are `KindUnsupported`. So is a reply
  showing that the URL does not serve JSON-RPC at all: HTTP 404, 405 or 410, or a redirect, which the client does not
  follow. When the refused request named a block (the end of a range, the block of a call, the number of a header),
  the pool remembers the highest refused block as that provider's **history floor** for that method for the cooldown
  period and sends requests at or below it elsewhere; a refusal that named no block, or a block within
  `HistoryFloorSlack` of the provider's head, makes the method unavailable instead. A floor is not a degradation and
  does not keep the provider from being pinned: it serves the blocks above it, which is all that following the head
  needs. A pinned request at or below the floor fails at once with `KindUnsupported`, and the caller pins another
  provider.
- A provider that refuses a block tag (`safe`, `finalized`) does not serve that tag. That is recorded per provider and
  tag for the cooldown period and reported in its status; it never counts against `eth_getBlockByNumber`, which the
  provider serves. Only a refusal by the provider starts or lengthens that period: a request the pool itself turned
  away because the tag is in its cooldown, or one that failed for another reason, does not. A pool whose chain needs
  the `finalized` tag (`RequireFinalizedTag`, set when the chain's finality policy is `tag`) does not return such a
  provider from `Pin`.
- A provider on which `eth_getLogs` or `eth_getBlockByNumber` is unavailable is not returned by `Pin` and is reported as
  `degraded` with the reason. A limit that was configured (a batch size of one) is not a degradation.

**Error classification.** A table maps (HTTP status, JSON-RPC error code, message pattern) to a `core.ErrorKind`. The
distinction that matters most is between "you are sending too many requests" and "this one request asks for too much":
providers report both with overlapping codes (`-32005`, `-32602`, HTTP 429, 413 or 400), and reacting to a range limit
by backing off, or to a rate limit by shrinking the range, stalls ingestion. The table is seeded from the messages
observed on public endpoints and every entry has a test. Where a range-limit message states the limit ("limited to a 200
range", "maximum of 100 blocks"), the pool remembers it for that provider and rejects larger ranges itself, so the
caller's search for a span that fits costs no further requests. A stated limit is remembered only from an error
classified as a range limit, and only when it is smaller than the span that was refused. An error the table does not
recognise is `KindUnknown`. Three rules settle cases the codes leave open:

- For `eth_getLogs` the code `-32602` decides nothing, because providers use it for range limits as well as for
  malformed requests, and neither does the text that usually comes with it ("invalid params", "invalid argument").
  Unless the message matches a range, response-size or rate pattern, the error is `KindUnknown`, not
  `KindInvalidRequest`. The client builds every `eth_getLogs` request itself, so a provider that calls one invalid
  is far more likely to be refusing it than to be right, and the read must be tried elsewhere.
- HTTP 413 with an unrecognised message means "ask for less" on `eth_getLogs` (`KindResponseTooLarge`) and
  `KindUnsupported` on every other method, whose requests do not get smaller by asking again.
- A call that fails after the caller's context has ended is `KindCanceled`, whatever the transport reported, and so is
  one that was still waiting for a token or a concurrency slot when that happened. Only the client's own per-request
  timeout is a provider fault (`KindTransient`).

**Chain identity.** A provider whose `eth_chainId` differs from the configured chain is disabled until restart and
reported with `KindFatal` in its status. A mistyped URL must not be able to feed one chain's logs into another chain's
tables. A call that is not pinned moves on to the next provider, as it does for any provider it cannot use: one bad
URL among good ones must not fail the chain. Only a pinned client returns the error.

**Secrecy.** A provider URL never appears in an error, a log line, a metric label, the database or the API. The pool
refers to a provider by name and by scheme and host. A provider whose key is part of the host name is configured with
`HideHost`, and is then referred to by name only. Transport errors are rewritten before they leave the package, because
the standard HTTP client embeds the full URL in its error strings.

**Limits.** Response bodies are read through a size limit; exceeding it is `KindResponseTooLarge`.

The pool exposes `ProviderStatuses()`. The process that holds a chain's lease writes a snapshot to table
`provider_status` at a fixed interval, so that any API process can serve it; rows of providers that are no longer
configured for the chain are deleted in the same transaction; a snapshot that names no provider deletes nothing. A
write that fails is counted and tried again at the next interval: the writer stops only when its context ends.

## 6. Following a chain

### 6.1 Finality policy

Each chain has a `core.FinalityPolicy`, set in configuration with the source that justifies it.

- `tag`: the final block is the block the node's `finalized` tag points at, minus `TagOffset` blocks.
- `depth`: the final block is the head minus `Depth` blocks. Used where the node's tag does not express the guarantee
  that matters (the configured policy for each chain is listed in the protocol part of this document).

On a chain shorter than the distance to subtract (`Depth` or `TagOffset` exceeds the height it is taken from), the final
block is block 0. A policy carries only the parameter of its mode: `Depth` is zero under `tag` and `TagOffset` is zero
under `depth`. Under `depth` the distance is taken from the block the upstream reported as `latest`.

The finalized block never moves backwards. An upstream that reports an older final block than the recorded one is
lagging, and the recorded block stands.

### 6.2 The block window

To detect reorganisations the service remembers blocks it has seen above the finalized block. It does not remember all
of them. The **block window** (`blocks` table) holds:

- the header of every block it read at least one matching log from, and
- the anchor of every range read.

This is a sparse subsequence of the canonical chain, and that is sufficient, because a block hash commits to the whole
chain below it: if the newest stored block is still canonical, so is every stored block beneath it that was read from the
same chain. Checking one block per observation therefore checks the window. The cost of following a chain is then a
handful of requests per poll, independent of how many blocks the chain produced in between, which matters on chains
with sub-second blocks read through rate-limited public endpoints.

What sparseness costs:

- The fork point of a reorganisation is known only to lie between two stored blocks, so the reported depth is an upper
  bound.
- Parent-hash linkage can be verified only where two adjacent heights are both stored. `BlockWindowWriter.Append` does
  verify it there, which on slow chains (where every block is an anchor) is every block.

Blocks at or below the finalized block are pruned: they can no longer be reorganised.

Invariants:

1. At most one canonical block per chain and height (enforced by a partial unique index).
2. Every transaction that appends to the window also records the chain position, so a non-empty window always has a
   recorded finalized block beneath it.
3. The live cursor's `next_block` is greater than the height of the stored tip.

The window has one writer at a time, and its callers see to that: every transaction that appends to it, orphans or
prunes blocks, rewinds, or records a position holds the row of the chain's live cursor (7.3 step 2). `internal/chain`
takes no lock of its own; `SetStatus` and `SetVerified` change one row of `chain_state` and need no more than that
row's own lock. Nothing locks a row of `chains`: every insert that references a chain holds a key-share lock on that
row until its transaction ends, so a stronger lock there would make unrelated transactions of the chain wait for one
another.

### 6.3 Observation

`ChainView.Observe(ctx, client)` looks at the chain once, through a client the caller has pinned, and returns a
`core.Observation`. It reads the window and never writes it.

1. Read the head (`latest`), the finalized block per policy, and the safe block when the policy says the chain has one.
   The three answers can come from different backends of one provider and need not agree. If the finalized or the safe
   block is above the reported head, the head was the stale answer, and the highest of the three is used as the head. A
   safe block below the finalized block is raised to it. Two answers at one height with different hashes contradict
   each other: `KindInconsistent`. So is, here and in every later step, a header whose number is not the one asked for
   or whose hash is zero. An upstream that refuses the `safe` tag (`KindUnsupported`) yields an observation without a
   safe block; any other failure of these reads is returned.
2. Apply monotonicity: if a finalized block `R` is recorded and the upstream's is lower, use `R`, with the recorded
   hash and time.
3. Check `R` where nothing else covers it. If the upstream's finalized block is at `R`'s height and has another hash,
   the finalized block was replaced. Otherwise, if no stored block is at or below the upstream's head (the window is
   empty, or the upstream is behind all of it) and that head is at or above `R`, read the upstream's block at `R`'s
   height (one more request): another hash there means the same. In both cases return a `Reorg` with
   `BeyondFinality`. Where a stored block is compared (steps 5 to 7) no extra read is needed, because every stored
   block descends from `R` (7.2 step 6). An upstream whose head is below `R` cannot be asked at all: `R` stands, and
   the caller sees a head below its own position.
4. If the window is empty, there is nothing more to check.
5. If the head is below the stored tip, the upstream is behind. Compare the newest stored block at or below the head: a
   match means "no reorganisation visible from here", and the observation is returned as it is (the caller treats it as
   stale); a mismatch is handled as in step 7. When no stored block is at or below the head, step 3 has compared `R`,
   and the observation is returned as it is.
6. Otherwise compare the block at the tip's height with the tip. Equal hash: no reorganisation.
7. On a mismatch, walk the window downwards in batches (`BlockWindow.Descending`, `HeadersByNumbers`) to the first
   stored block whose hash still matches. That block is the `Ancestor`. The batches grow: 1, 4, 16, and from then on
   `chain.WalkBatchSize` stored blocks. Most reorganisations are a block or two deep, and finding that out should not
   cost a rate-limited endpoint 64 headers. If no stored block matches, the ancestor is the recorded finalized block,
   provided its hash still matches; if it does not, `BeyondFinality`. `Orphaned` is every stored block above the
   ancestor.

A `Reorg` beyond finality has no ancestor. Its `Orphaned` is `R` followed by every stored block, and its `OldTip` is the
stored tip, or `R` when the window is empty.

Whatever path an observation took, if it reports no reorganisation beyond finality and the upstream's head is at or
above `R`, it has compared `R`, or a stored block that descends from `R`, with what the upstream serves. 7.4 relies on
this.

### 6.4 What an observation does and does not prove

After an observation without a reorganisation, the stored tip is on the upstream's canonical chain, and so is every
stored block below it that was read from that chain. Combined with the finalized block reported in the same observation,
everything stored at or below the finalized height is final.

The residual risk is a range read whose logs and anchor came from different forks (a provider that splits a batch across
backends, during a reorganisation). The checks in 7.2 catch this whenever the affected blocks contain matching logs on
the fork the logs came from. They cannot catch a log that exists only on the fork the anchor came from: the read simply
lacks it. Such a log is found when its block becomes final and the range is read again (section 8). The exposure is
therefore a rare race whose effect is a log observed late, never a log lost. How late: the chain's finality delay plus
the time the reconciler takes to reach that range, which depends on its interval and span and grows when a pass ends
inconclusive and is repeated.

## 7. Ingestion

### 7.1 Streams and cursors

Progress is kept per chain in `ingest_cursors`.

- One **live** stream per chain. It starts at a configured block (a number, the head minus a count, or the finalized
  block at first start) and follows the head indefinitely. `next_block` is the first block not yet ingested.
- Any number of **backfill** streams, each a bounded range of final history with its own cursor. They are created when
  an operator asks for history, when the live stream starts far behind the finalized block (the backlog is split into
  segments and the live cursor jumps to the finalized block, so that current data arrives first while history fills
  in), and when the log filter gains addresses (7.5).

Backfill streams only ever read blocks at or below the recorded finalized block, so they never interact with
reorganisations.

### 7.2 The live cycle

The engine for a chain runs this loop while it holds the chain's lease.

1. `Pin` a provider. On `ErrNoProvider`, back off and try again; once this has lasted `DegradedAfter` the chain is
   `degraded` and an `all_providers_down` incident stays open until a pin succeeds.
2. `Observe`. On error, back off (capped exponential with jitter) and retry. If the observation is stale (head below the
   stored tip, no reorganisation), record it, and after `StaleObservations` in a row release the pin so that the pool
   can choose again.
3. If the observation carries a `Reorg`, run the rollback transaction (7.4) and start the loop again.
4. Choose a range: `from = next_block`, `to = min(head, from + span - 1)`. If `from > head`, record the position (7.3)
   and wait for the next poll.
5. `logs, anchor = Logs(filter, from, to)`. On `KindRangeTooLarge` or `KindResponseTooLarge` shrink the span (7.6) and
   try again. A read that returns more than `MaxLogsPerBatch` logs is treated the same way: it is discarded and the
   range is read again with the smaller span, unless the range is a single block, which is written whole. On
   `KindUnsupported` release the pin and start the loop again: the pool has set that provider aside (5.2).
6. Fetch the headers of the distinct blocks that contain logs (`HeadersByNumbers`; the anchor already covers its own
   height), and in the same call the header at the height of the stored tip, or of the recorded finalized block when
   the window is empty. Every log's block hash must equal the hash of the header at its height, and that last header
   must have the stored hash: the range was then read from a chain that contains what is already stored, which is what
   lets one comparison per observation vouch for the whole window (6.2). A mismatch means the upstream changed its
   mind between two reads: `KindInconsistent`, abandon the cycle, observe again. Set each log's `BlockTime` from its
   header.
7. Run the write transaction (7.3).
8. If the stream is at the head, sleep for the poll interval (jittered); otherwise continue immediately.

While the range lies entirely at or below the recorded finalized block the engine is reading history: it skips steps 2
and 3 except for a periodic refresh, compares nothing with stored blocks in step 6, and appends nothing to the window.

### 7.3 The write transaction

One transaction per range, `READ COMMITTED`, in this order (the order is the lock order; keep it):

1. `LeaseManager.CheckFence(tx, lease)` with the engine's lease on `ingest/<chain id>`. `ErrFenced` ends the engine:
   another process owns the chain now, or an operator revoked the lease (7.7).
2. `SELECT ... FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live' FOR UPDATE`. `next_block` must equal `from`
   and the stream must be `active`; otherwise roll back and start the cycle from fresh state.
3. `BlockWindowWriter.Append` the log-block headers and the anchor that lie above the finalized block.
4. Insert the logs: `INSERT ... ON CONFLICT (chain_id, block_hash, log_index) DO UPDATE SET canonical = TRUE,
   orphaned_at = NULL WHERE NOT raw_logs.canonical`. A log that is already stored and canonical is left alone; a log
   whose block was orphaned and is canonical again is restored.
5. `BlockWindowWriter.SetPosition`, and `SetStatus` when the status changed.
6. `LogSink.Project`, once, with a `core.Change` that carries the batch (every log of the range, new or not, and the
   finalized height) and the position just recorded (head, safe and finalized blocks, the finalized block recorded
   before, and when the previous position was recorded).
7. If the finalized block advanced: `BlockWindowWriter.Prune` through the finalized height.
8. Advance the cursor to `to + 1`.
9. Commit.

When there is nothing to read (`from > head`) the engine still records the position, in a transaction that consists of
steps 1, 2, 5, 6, 7 and 9, at most once per poll; its `Change` has no batch. A backfill segment is written by the same
transaction without steps 3, 5 and 7, against its own cursor, and its `Change` has no position.

The sink is called once per transaction, with everything the transaction changes for the chain, so that it can take
its own locks in one pass after the engine's (the protocol part of this document says which). No transaction of the
engine calls it twice.

Every insert that references `chains` takes a key-share lock on the chain's row. No statement of the service takes a
lock that conflicts with it (6.2), so those locks are not part of the order.

Either all of this happens or none of it. A crash before the commit leaves the cursor where it was, and the range is
read again on restart; because inserts are keyed by the log's identity and the sink is idempotent, reading a range twice
changes nothing. This is how at-least-once reading becomes exactly-once state.

A failed cycle is retried with capped exponential backoff and jitter, whatever the error. What differs is whether the
failure counts against the range. A failure that says nothing about the range does not count: `KindTransient`,
`KindRateLimited` and `KindCanceled` (the database or a provider is unavailable, or the process is shutting down); if it
persists the chain becomes `degraded` (7.7). Any other failure of the write transaction or of the sink counts,
including `KindUnknown`: it is not known to pass by itself. One transient database error counts as well: a statement
of the write transaction that the server cancelled for running longer than `coord.TxStatementTimeout`
(`store.IsStatementTimeout`). It says the range is more work than one transaction may do, so the span is halved (7.6)
and, when that does not help, the stream halts like any other range that keeps failing instead of retrying for ever.
After `PoisonAttempts` consecutive counted failures on the same range the stream halts (`status = 'halted'`,
`halt_kind = 'range_failed'`, with the reason), the chain is set to `halted` and a `chain_halted` incident opens. The
engine never skips a range to get past an error; 7.7 says how a halted stream resumes.

### 7.4 Rollback

For a `Reorg` that is not beyond finality, one transaction:

1. `CheckFence`, then lock the live cursor.
2. `BlockWindowWriter.Orphan(above = ancestor height)`.
3. `UPDATE raw_logs SET canonical = FALSE, orphaned_at = $now WHERE chain_id = $1 AND canonical AND block_number >
   $ancestor RETURNING block_number, block_hash`.
4. `LogSink.Project` with the distinct blocks of those logs as `Reverted`.
5. Insert a `reorgs` row: `depth = old tip height - ancestor height`, with the counts of orphaned blocks and logs.
6. Set the cursor to `ancestor height + 1`.
7. Commit.

The next cycles re-read the range on the new chain. Logs are marked, not deleted: the record of what was observed on the
abandoned fork is kept. A block that was orphaned by this procedure but is in fact still canonical (possible, because
the ancestor is a lower bound on the fork point) is restored by step 4 of the write transaction and re-applied to the
sink.

A `Reorg` beyond finality means one of three things: the provider served a chain that is not the canonical one, the
finality policy is too optimistic for this chain, or the chain really did replace a final block. The engine first rules
out the provider. It asks for a second opinion (`PinOther`) and observes again through that provider. The opinion of a
provider that is behind settles nothing, because it may simply not have seen the replacement yet: the second provider
counts only if its head is not older than the first provider's head by more than `MaxHeadLag`, measured on block
timestamps. One that is behind is released and the next is asked (`PinOther` avoiding both). A provider agrees with the
record when its observation reports no reorganisation beyond finality: such an observation has compared the recorded
finalized block, or a stored block that descends from it, with what the provider serves (6.3). What the provider's own
`finalized` tag says plays no part, because a tag that is behind contradicts nothing.

- A current second provider agrees with the recorded finalized block: the first one was wrong. `Distrust` it, keep
  the second provider's observation, and carry on. Nothing halts. Should it be the second provider that was wrong, the
  contradiction returns as soon as it catches up, and the engine halts then; in the meantime it has stored only data
  that agrees with what it already had.
- The second provider also contradicts the record, or no other current provider is left: the engine changes no data.
  In one transaction it records the reorganisation with `beyond_finality = TRUE` (its `depth` counts the heights from
  the old tip down to and including the recorded finalized block), halts the live stream
  (`halt_kind = 'finality_violation'`), sets the chain to `halted` and opens a `reorg_beyond_finality` incident. What
  the service already reported as final is in doubt, and a person has to decide what happens next (7.7). The node
  software behaves the same way (`docs/research/chainlink-node.md`).

### 7.5 Filters

A chain's `core.LogFilter` is the set of contract addresses and event signatures to index. Its fingerprint is stored
with the live cursor. When the configured filter differs at start-up:

- addresses or signatures were only removed: store the new filter, nothing else;
- otherwise: in one transaction store the new filter on the live cursor and create backfill streams over
  `[live.from_block, live.next_block - 1]`, with a filter of just the added addresses when the signatures are
  unchanged, and the whole new filter when they are not.

Backfill reads only final blocks, so the logs of a newly added address in blocks that are not yet final are picked up
as those blocks become final. This is the one situation in which a log is knowingly discovered late, it lasts for one
finality delay after a configuration change, and it is documented as a limitation.

### 7.6 Bounded work and back-pressure

Nothing in the engine queues without bound, and every stage waits for the one after it.

- The live stream is sequential: it does not fetch the next range until the previous one is committed.
- Backfill segments are processed by a fixed number of workers per chain (`BackfillWorkers`). Each worker is itself
  sequential. More segments than workers simply wait.
- All of them share the provider pool, whose token buckets and concurrency limits make a slow or rate-limited provider
  slow the readers down instead of failing them.
- All of them share the database pool, whose size bounds concurrent transactions.
- The range span adapts, by these rules. `good` is the span of the stream's last successful read, on whichever
  provider.
  - A read fails with span `s` because the provider refuses the span as such (`KindRangeTooLarge`) or because the range
    holds too much (`KindResponseTooLarge`, more than `MaxLogsPerBatch` logs, a statement timeout in the write
    transaction). The ceiling becomes `good` if `good < s`, and `max(1, s/2)` otherwise, and it holds for `SpanMemory`
    from this failure. The span becomes the ceiling in the first case and `max(1, s/2)` in the second.
  - A read succeeds. The span grows by one eighth, and by at least one block, up to `MaxSpan` and, while a ceiling
    holds, up to the ceiling.

  Against a limit the provider does not state, a stream that has read successfully before therefore settles just under
  the limit at the cost of one refused request, and tries a larger span once per `SpanMemory`; a stream that has not
  yet succeeded halves until it does. Requiring `good < s` matters after a failover: a span that worked on the previous
  provider and is refused by the new one is halved, not tried again. A single block that is refused as too large is
  the provider's problem when it is a range limit (5.2) and counts against the range when it is a response limit (7.3).

### 7.7 Status, halting and resuming

`chain_state.status` is `syncing` while the live stream is more than `LiveLagBlocks` behind the head, `live` otherwise,
`degraded` when no observation has succeeded for `DegradedAfter` or the head has not advanced for `HeadStallAfter`, and
`halted` while the live stream is halted.

A stream halts for one of two reasons, and they end differently.

- **A range that keeps failing** (`range_failed`, 7.3). The engine tries the range again every `HaltedRetryInterval`.
  The first success makes the stream active again and resolves the incident. Deploying a fix, or the disappearance of
  whatever made the range fail, is all the recovery needs.
- **A finality violation** (`finality_violation`, 7.4). Nothing is retried. The stream stays halted until an operator
  runs `sentinel chain resume --chain <name>`, which is the record that someone looked. On its own the command
  re-activates the stream, which is enough when the cause was a provider that has since been removed or repaired. With
  `--rewind-to <block>` it first discards everything above that block, including blocks recorded as final: it runs the
  rollback of 7.4 with that block as the ancestor (taking the orphaned blocks from `raw_logs`, since the window no
  longer holds them), calls `BlockWindowWriter.Rewind`, and sets the cursor to the block after it. That is the recovery
  when the finality policy was wrong and has been corrected in the configuration. The block must be below the recorded
  finalized block, which is the one in doubt. Naming it is the operator's statement that the chain up to and including
  it is still final: what was derived at or below it stands, and the chain continues as one followed for the first
  time from the next block. The recorded safe and finalized blocks are cleared until the next observation, so the first
  position that reaches the sink after a rewind carries no previous finalized block; the sink keeps what it already
  has (a fact it has recorded is never derived a second time). The verified height is lowered to that block if it was
  above it, and reconciliation carries on from there: what it had already verified is not read again.

  Choosing the block is the operator's decision, and `sentinel chain inspect --chain <name>` supplies the evidence for
  it. The command changes nothing: it walks the block hashes stored for the chain (`raw_logs`) downward from the
  recorded finalized block, asks a provider for the header at each height, and prints the highest stored block the
  provider still serves with the same hash, together with the first one it does not. The former is the natural
  argument for `--rewind-to`.

`chain resume` runs as one transaction that, in this order, calls `LeaseManager.Revoke` on the chain's lease, locks the
cursor, refuses a stream that is not halted (rolling everything back, the revocation included), makes its changes and
resolves the incident. The lease row comes first because it is first in the lock order of 7.3: an engine holds it
before it asks for the cursor, and a command that took them the other way round could deadlock with it. The revocation
is what makes the command safe to run while engines are up: whichever process holds the lease fails its next fence
check or renewal, drops what it has in memory, and the next holder starts from the stored state.

## 8. Finality reconciliation

Reading at the head is fast and can be wrong in the ways section 6.4 describes; reading final blocks is slow and
authoritative. The reconciler closes the gap: once blocks are final it reads them again and compares.

It runs inside the chain engine, under the same lease. For each pass:

1. `from = verified + 1` (initially the live stream's `from_block`), `to = min(from + span - 1, finalized,
   live.next_block - 1)`. Nothing to do when `from > to`.
2. Read `Logs(filter, from, to)` and the log-block headers, as in 7.2, through `PinOther` so that the second read comes
   from a different provider than the first. With a single usable provider (`ErrNoProvider`) the pinned one is read
   again; the pass is then a check against what the provider says now that the range is final, which still covers the
   case in 6.4.
3. Compare with the stored canonical logs of the range by identity (block hash, log index) and content.
4. If they are equal: record a `match` and move `verified` to `to`.
5. If they differ: read the range a second time, again from another provider where possible. Only a difference present
   in both reads is acted on. If the two reads disagree with each other, record `inconclusive`, change nothing, and
   try the range again later; one bad answer from a provider must not be able to destroy good data.
6. To repair, in one transaction that begins with `CheckFence`: every block hash that appears in a difference is
   **affected**. Mark all stored logs of affected block hashes that the chain does not have as non-canonical; insert
   the chain's logs at the affected heights with source `reconcile`; call `LogSink.Project` once, with the affected
   blocks as `Reverted` and the confirmed read of the whole range as the batch, so that the derived state of those
   blocks is rebuilt from what the chain has; record a `repaired` run with the counts; open a
   `reconciliation_mismatch` incident with the range and the log identities as evidence; move `verified` to `to`.

`chain_state.verified_number` is therefore a statement about data quality: every block at or below it was read at least
twice, at least once after it became final, and the store matches.

## 9. Coordination

### 9.1 Leases and fencing

`core.LeaseManager`, table `leases`. A lease names a piece of work (`ingest/<chain id>`, `alerts/evaluator`,
`maintenance/retention`) and has a holder, an expiry and a **fencing token** that increases every time the lease changes
hands. A holder name identifies one run of one process: it is random per process start.

- `Acquire` inserts the row, or takes it over if it has expired, incrementing the token. Otherwise `ErrLeaseHeld`,
  also when the unexpired lease is the caller's own. Finding a lease live does not wait for a row lock: the expiry is
  part of the statement that would take it.
- `Renew` extends the expiry if the caller's token and holder are still current and the lease has not yet expired by
  the caller's clock. Otherwise `ErrLeaseLost`: a lease that ran out is lost, whether or not anyone has taken it, and
  its former holder acquires it again like anyone else. The whole call, from waiting for a connection to the commit,
  is bounded by what is left of the lease; when that time is up it fails and the lease counts as not renewed.
- `Release` expires the lease immediately. The row stays, so that the token never restarts.
- `CheckFence(tx, lease)` runs `SELECT holder, fencing_token ... FOR SHARE` and compares both. The row lock makes a
  concurrent takeover wait until the checking transaction ends, so the check and the protected write are atomic with
  respect to a change of holder. Expiry is not part of the check: a holder whose lease has run out but has not been
  taken over is still the only writer. Before it reads the row, `CheckFence` sets `statement_timeout` and
  `idle_in_transaction_session_timeout` to `TxStatementTimeout` for the rest of the transaction (`SET LOCAL`). The
  first bounds every statement. The second makes the server end a transaction whose client stops between two
  statements, so that the share lock of a frozen process cannot hold up a takeover for longer than that.
- `Revoke(tx, name)` increments the token and expires the lease inside the caller's transaction. It is how an operator
  command invalidates whatever the current holder has in memory (7.7).

Expiry is judged by the application clock and exists for liveness: work moves when a holder dies. It cannot provide
safety, because a holder can stall past its expiry without noticing (a long pause, a frozen virtual machine, a
partition) and then continue. Safety comes from `CheckFence` inside every protected transaction.

The token matters even though the cursor is also compared inside the transaction. Without it: process A reads a range
at height 100 and stalls. Process B takes over, detects a reorganisation, rolls the cursor back to 98 and ingests up to
100 again on the new fork. A resumes and finds the cursor at 100, exactly where it expects it, and commits logs from the
abandoned fork as canonical. The cursor has the same value but not the same history; the token tells them apart.

The holder is compared as well because the token is only unique while the database keeps every commit. After a failover
to a replica that lacks the latest commits, a token can be issued a second time; the holder name differs.

A holder renews at a third of the lease duration. If it cannot renew before its own clock says the lease expired, it
stops starting new work without waiting to be fenced. `core.LeaseRunner`, implemented in `internal/coord`, is that loop,
and every leased role runs under it, so that all of them behave alike when a lease is lost: it waits for the lease,
trying every `StandbyInterval`; runs the role with a context that ends when the lease is lost or could not be renewed in
time; releases the lease when the role returns; and starts over, with a new token, after a loss or after the role
reports `ErrFenced`. Before it starts over it waits one `StandbyInterval`, so that a role that is fenced every time
cannot spin. The expiry is watched independently of the renewal: a renewal that does not return does not delay the
moment at which the role's context ends.

The share lock has a cost: `Renew` updates the lease row and waits behind every protected transaction that is open.
Protected transactions are therefore kept short. Batch limits (7.6) keep them well under a second in normal operation,
every statement in one runs under `TxStatementTimeout` (set by `CheckFence`, above), and `Renew` is bounded by the
remaining lifetime of the lease so that it fails rather than wait past the holder's deadline. A transaction that
outlives the lease can still commit safely, because a takeover has to update the same row and waits for it.

### 9.2 Outbox

`core.Outbox`, table `outbox`. A side effect that must follow a state change (an alert notification after an incident
opens) is written as a row in the same transaction as the change. A delivery worker later claims rows
(`FOR UPDATE SKIP LOCKED`, so workers do not block one another), performs the side effect, and acknowledges.

- A message exists if and only if the change committed.
- Delivery is **at least once**: a worker that crashes after delivering and before acknowledging leaves the row to be
  claimed again when its visibility period ends. Each message carries `(topic, key)`; consumers treat it as an
  idempotency key, and outgoing webhooks send it as a header.
- A failed delivery is retried at a time the worker chooses (exponential backoff with jitter). After `MaxAttempts` the
  message is buried: kept for inspection, never claimed again, counted in a metric.
- A worker owns a message from the moment it claims it until another worker claims it, which can happen once the
  visibility period is over. `Retry` and `Bury` from a worker that no longer owns the message change nothing and return
  `ErrClaimLost`; `Ack` skips such a message. So that one message is not in flight twice, a worker abandons a delivery
  after `DeliveryTimeout`, which may be at most half of `OutboxVisibility` (the configuration is rejected otherwise).
  A consumer name identifies one worker of one process run. The table cannot tell two claims by the same name apart,
  so a worker never acknowledges, retries or buries a delivery it has abandoned.

### 9.3 Incidents

`core.IncidentStore`, table `incidents`. `Open` opens an incident or refreshes the one already open for the same
`(kind, key)`; a partial unique index guarantees there is only one. `Resolve` closes it. Both run in the caller's
transaction and enqueue an outbox message when the incident changes state, so an alert is sent if and only if the
incident transition committed.

A refresh replaces the severity, title, summary and evidence of the open incident. The messages have topic `incident`
and key `<incident id>/opened`, `<incident id>/resolved`, or `<incident id>/escalated/<severity>/<t>` when a refresh
raises the severity, where `t` is the time of the refresh in Unix milliseconds; a refresh that does not raise it
enqueues nothing. The time is part of the key because a severity can fall and rise again, and the second rise is a new
transition that must not be mistaken for a repetition of the first. The payload is a `core.IncidentEvent` (the id, the
transition and the severity at that moment). The consumer reads the incident itself, so what it delivers is current. An
incident that opens again after it was resolved is a new incident with a new id.

### 9.4 Retention

Some tables only ever grow: every reconciliation pass adds a row, every delivered alert leaves one, and orphaned logs are
marked instead of deleted. A retention job in the indexer role, a singleton under the lease `maintenance/retention`,
deletes what is past its period, at most `RetentionBatch` rows per transaction so that it never holds long locks:

| Rows | Kept for |
|---|---|
| Delivered `outbox` messages | `OutboxRetention` |
| `reconciliation_runs` with outcome `match` | `ReconcileRunRetention` |
| `raw_logs` that are not canonical | `OrphanedLogRetention` |

Everything else is kept: reorganisations, incidents, buried messages, and reconciliation runs that repaired something or
were inconclusive are the record of what went wrong. Each owning package exposes the delete for its own table as a
function that runs in the caller's transaction and takes the cutoff time and the batch limit, for example
`coord.PruneOutbox(ctx, tx, cutoff, limit) (deleted int, err error)`; likewise `ingest.PruneReconciliationRuns` and
`ingest.PruneOrphanedLogs`. `internal/maintenance` schedules them, each call in a transaction of its own that begins
with `CheckFence` on the retention lease.

## 10. Projection seam

`core.LogSink` is the boundary between this foundation and everything that understands CCIP. It has one method,
`Project`, which the engine calls once in every transaction that changes what is known about a chain, with a
`core.Change`: the blocks that stopped being canonical, the canonical logs of the range just stored, and the position
just recorded (head, safe and finalized block). Any of the three can be absent. The call happens inside the
transaction in which the engine records the same facts. The sink's obligations (idempotent, order-insensitive across
chains, reversible, no side effects outside the transaction) are stated on the interface; the protocol part of this
document says how the message projector meets them.

## 11. Failure model

| Failure | What happens | Why it is safe |
|---|---|---|
| Process killed at any point | The open transaction rolls back. On restart the engine re-acquires the lease and re-reads from the cursor. | Cursor, logs and derived state commit together (7.3). |
| Same log delivered twice (replay, overlapping ranges, provider duplicates) | The insert conflicts on the log's identity; the sink sees it again. | Primary key `(chain_id, block_hash, log_index)`; idempotent sink. |
| Events of one message arrive in any order across chains | Each is recorded when it arrives. | Derived state is a function of the set of canonical logs, not of arrival order (section 10). |
| RPC timeout, connection error, 5xx | Retried with backoff and jitter, on another provider if there is one; repeated faults open the provider's circuit. | 5.2. |
| Rate limited | Provider paused for the indicated delay; callers wait on the token bucket. | Classified separately from range limits (5.2). |
| Range or response too large | The span shrinks and the read is repeated. | 7.6. |
| Every provider of a chain down | The engine keeps retrying with capped backoff; the chain becomes `degraded`; other chains are unaffected. | One engine per chain; no shared lock. |
| Provider lags | A read past its head fails on the anchor; an observation below the stored tip is treated as stale; the pool prefers current providers. | 5.1, 6.3. |
| Provider follows another fork | Appears as a reorganisation and is handled as one; the pin is sticky so the service does not alternate. | 6.3, 7.4. |
| Reorganisation above the finalized block | Detected at the next observation; orphaned logs are marked, derived state reverted, the range re-read. | 7.4. |
| Reorganisation at or below the finalized block | The chain halts with an incident. No data is changed. | 7.4. |
| Logs and anchor of one read from different forks | Usually caught by the block-hash checks; otherwise repaired when the range becomes final. | 6.4, section 8. |
| Database unreachable or restarted | Transactions fail and are retried with backoff without counting against the range; leases cannot be renewed, so engines stop at their local expiry and re-acquire later. | No partial state; `CheckFence` covers the hand-over; `store.Classify` separates this from a statement that can never succeed. |
| A process stalls while holding a lease | Another process takes over; the stalled process's next write fails `CheckFence`. | 9.1. |
| Clocks of two processes disagree | A lease may change hands early or late. | Clocks affect liveness only (9.1). |
| A log the sink cannot process | The stream halts with an incident after `PoisonAttempts`, and tries the range again at a slow interval. | Never skipped (7.3); resumes by itself once the cause is gone (7.7). |
| A provider serves a chain that contradicts a final block | A second provider is asked. If it confirms the record, the first is set aside and nothing halts; otherwise the chain halts for an operator. | 7.4, 7.7. |
| A provider cannot serve one method, or history below some depth | The method is marked unavailable on that provider for a cooldown and the provider is not pinned; requests go elsewhere. | 5.2. |
| PostgreSQL loses acknowledged commits (failover to a replica that was behind) | All state moves back to the same earlier point together and ingestion repeats from there. A fencing token may be issued twice. Alerts already delivered may be delivered again. | Data, cursors and leases are in one database; the fence check compares the holder as well as the token (9.1); delivery is at-least-once (9.2). |
| Delivery worker crashes after sending an alert | The alert is sent again after the visibility period. | At-least-once with an idempotency key (9.2). |
| One provider returns a wrong answer for a final range | The second read disagrees; the pass is inconclusive and nothing changes. | Section 8, step 5. |

## 12. Time

All code that reads the time, waits or schedules does so through `core.Clock`. Production code is given
`core.SystemClock`; tests are given the fake clock and advance it explicitly. Everything that decides when the service
does something is covered: polling, backoff, rate limiting, circuit and cooldown timing, lease expiry, visibility
periods, status thresholds, retention. Direct use of `time.Now`, `time.Since`, `time.Sleep`, `time.After`,
`time.AfterFunc`, timers and tickers is forbidden by the linter everywhere outside `cmd/` and `internal/core/clock.go`.
Randomness (jitter) comes from an injected, seedable source.

`core.Clock` offers `Now`, `Sleep` and `NewTimer`, and no `After`. A wait that can be abandoned is written with a timer
that is stopped when it is no longer needed, so that a test can know exactly which goroutines are waiting on the clock.
Timers behave like `time.Timer` since Go 1.23: after `Stop` or `Reset` returns, no earlier value is delivered.

One use of the wall clock remains: a context deadline that bounds a single I/O call (an HTTP request, a database
statement). It protects against a peer that never answers, and the outcome of a test must not depend on one expiring;
tests that need a timeout to happen make the fake upstream return the error.

Every timestamp stored in the database is supplied by the application clock, never by `now()`, so that tests control it.

## 13. Storage conventions

- Hashes and addresses are `BYTEA` with a length check.
- EVM chain ids are `BIGINT`. CCIP chain selectors are unsigned 64-bit values that exceed `BIGINT`; they are
  `NUMERIC(20,0)` and cross the SQL boundary as decimal text with an explicit cast.
- Rows invalidated by a reorganisation are marked (`canonical = FALSE`), not deleted.
- Migrations are forward-only SQL files, applied by the embedded runner under an advisory lock. An applied migration
  file is never edited.
- SQL is written by hand and lives next to the code that owns the table (section 3). Each table has one owning package.

## 14. Test kit

Tests are deterministic: no sleeps, no fixed ports, no shared state, seeded randomness. `internal/testkit` provides what
that requires. Signatures below are the contract; additions are welcome, removals are not.

```go
// Clock: a core.Clock that only moves when the test moves it.
func NewClock(start time.Time) *Clock
func (c *Clock) Advance(d time.Duration)                            // one jump; fires what is due, in deadline order
func (c *Clock) Set(t time.Time)
func (c *Clock) AwaitWaiters(ctx context.Context, n int) error      // blocks until n waits are pending
func (c *Clock) Run(ctx context.Context, d time.Duration, waiters int) error // advances by d, one deadline at a time

// Database: a fresh, migrated, uniquely named database on the shared server, dropped when the test ends.
// It is cloned from a template database keyed by migrate.Hash, built once under an advisory lock and given its
// final name only when its migration has completed. The server comes from SENTINEL_TEST_DATABASE_URL. If it
// refuses connections the test is skipped, unless SENTINEL_TEST_REQUIRE_DB=1 (set by make), in which case it fails.
func NewDB(t testing.TB) *pgxpool.Pool
func NewDBURL(t testing.TB) (*pgxpool.Pool, string)                        // and the URL of that same database
func SeedChain(t testing.TB, pool *pgxpool.Pool, seed ChainSeed) ChainSeed // inserts a chains row, with defaults

// Chain: a scripted in-memory EVM chain with deterministic block and transaction hashes.
type LogSpec struct {            // one log; logs with the same non-empty Tx in a block share a transaction
    Address core.Address; Topics []core.Hash; Data []byte
    Tx string; From core.Address; To *core.Address; Input []byte
}
func NewChain(t testing.TB, id core.ChainID, opts ...ChainOption) *Chain   // WithGenesisTime, WithBlockTime, WithSeed
func (c *Chain) Mine(n int) []core.Header                                  // n blocks without logs
func (c *Chain) MineBlock(logs ...LogSpec) (core.Header, []core.Log)       // one block with these logs
func (c *Chain) Reorg(depth int, blocks ...[]LogSpec) []core.Header        // replace the top `depth` blocks
func (c *Chain) ReorgFinalized(depth int, blocks ...[]LogSpec) []core.Header // the same, through the finalized block
func (c *Chain) SetFinalized(number uint64)
func (c *Chain) SetSafe(number uint64)
func (c *Chain) FinalizeBehind(depth uint64)                               // finalized follows the head at a distance
func (c *Chain) Head() core.Header
func (c *Chain) HeaderAt(number uint64) (core.Header, bool)                // canonical chain, for assertions
func (c *Chain) CanonicalLogs(f core.LogFilter, from, to uint64) []core.Log
func (c *Chain) HandleCall(address core.Address, h CallHandler)            // answers eth_call to that address
func (c *Chain) Client() *Upstream                                         // a new upstream node

// Upstream: one node's view of the chain. Implements core.ChainClient.
func (u *Upstream) Freeze()                                  // keep serving the chain as it is now (stale, or an orphaned fork)
func (u *Upstream) Thaw()
func (u *Upstream) Lag(blocks uint64)                        // a node that many blocks behind: head, safe and finalized
func (u *Upstream) Fail(method Method, err error, times int) // the next calls of a method fail
func (u *Upstream) MaxRange(blocks uint64)                   // larger spans fail with KindRangeTooLarge; 0: no limit
func (u *Upstream) MaxResults(logs int)                      // larger results fail with KindResponseTooLarge; 0: no limit
func (u *Upstream) DisableTag(tag core.BlockTag)             // KindUnsupported
func (u *Upstream) SplitReads(logsFrom *Upstream)            // Logs: logs from another view, anchor from this one; nil ends it
func (u *Upstream) OnCall(fn func(Call))                     // runs before each call is answered; nil removes it
func (u *Upstream) Calls() []Call

// Pinner over several upstreams, with the choice under test control. Implements core.Pinner and core.ChainClient.
// PinOther returns the first upstream that is neither behind one of `avoid` nor distrusted; Pin skips distrusted ones.
func NewPinner(upstreams ...*Upstream) *Pinner
func (p *Pinner) Use(index int)
func (p *Pinner) Distrusted() []int                          // indices passed to Distrust, in order
func (p *Pinner) PinsTaken() int                             // pins handed out so far
func (p *Pinner) PinsActive() int                            // pins not yet released

// Supporting declarations.
type ChainOption func(*chainConfig)
func WithGenesisTime(t time.Time) ChainOption
func WithBlockTime(d time.Duration) ChainOption
func WithSeed(seed any) ChainOption                          // a string or an integer; another seed gives other hashes
type ChainSeed struct{ ... }                                 // the columns of a chains row; zero values take defaults
type CallHandler func(ctx context.Context, data []byte, at core.BlockRef) ([]byte, error)
type Method string                                           // names a core.ChainClient method (MethodLogs, MethodCall, ...)
type Call struct{ Method Method; ... }                       // one call an Upstream received, with its arguments
```

What the kit guarantees, because tests in every package lean on it:

- **Clock.** `Advance` is a single jump: every wait that is due fires, in deadline order, and a goroutine woken by it
  sees the time after the jump. A pending wait is a goroutine blocked in `Sleep` or a timer that is armed; nothing else
  is counted. `Run` is for code that waits on the clock again each time it wakes (a renewal loop, a poller): it waits
  until `waiters` waits are pending, jumps to the earliest deadline or to the end of `d`, whichever comes first, and
  repeats, so such a loop runs as often as it would in real time. Timers follow `core.Timer` exactly, including one
  created or reset with a duration of zero or less, which fires at once, as it does on the system clock. The value a
  timer delivers is its deadline, which after a long jump is earlier than the clock's time; code that needs the current
  time asks the clock.
- **Chain.** A block's hash is a function of the script: chain id, seed, height, parent, timestamp and contents. A
  labelled transaction's hash is a function of chain id, seed and label, not of its block, so the same label mined
  again after a reorganisation is the same transaction in a new block; an unlabelled log is its own transaction, whose
  hash depends on where it was mined. A label is used once on the canonical chain: mining it a second time without a
  reorganisation in between fails the test. The chain keeps `finalized <= safe <= head`. `Reorg` fails the test when it
  would replace the finalized block; a test that means to violate finality says so with `ReorgFinalized`, which keeps
  the finalized height, so the block at that height changes.
- **Upstream.** Every answer of one call comes from one view of the chain. A call that arrives with a context that has
  already ended fails with that context's error and consumes nothing that was scripted. Returned values are copies.
  Reading a chain costs time in proportion to what is returned, not to the length of the chain. A script that cannot
  mean anything (an unknown method or tag, a failure count that is not positive, a negative limit) fails the test and
  changes nothing. The errors an upstream returns name the `core.ChainClient` method in `Op`, where the production
  client names the JSON-RPC method.

`internal/testkit/rpcserver` serves a `*testkit.Upstream`, one node's view of a scripted chain, as JSON-RPC over HTTP
on `127.0.0.1:0`, including batches, EIP-1898 block parameters and `eth_call`. It can be told to answer with HTTP
errors, `Retry-After`, provider-style range and rate errors, held or truncated bodies, malformed JSON, a refusal of
batches or of the EIP-1898 form, or another chain id, and it records the requests it received.
`internal/testkit/faultproxy` is a TCP proxy for any backend (PostgreSQL in particular) that can cut established
connections, refuse new ones, hold traffic without closing the connection, and restore service.

## 15. Build and verification

Everything is driven by `make`; continuous integration calls the same targets and nothing else. The Makefile un-exports
`GOROOT` and takes its file lists from `git ls-files`, so untracked local files are never formatted, linted or scanned.
Tools (linter, vulnerability scanner, secret scanner, code generators) are pinned to exact versions in the Makefile and
run without a system-wide install.

| Target | What it does |
|---|---|
| `make verify` | The gate: format check, `go vet`, lint, build, unit tests with the race detector and shuffled order. Needs PostgreSQL (`make test-db-up`). |
| `make test` | Unit tests only. |
| `make integration` | Full-stack tests: the real binary against the JSON-RPC test server and PostgreSQL. Runs serially. |
| `make e2e` | Local chains with real contracts: send, execute, forced reorganisations. |
| `make bench` | The ingestion benchmark; writes raw results to `bench/results/`. |
| `make security` | Vulnerability scan of dependencies; secret scan of the working tree and of the git history. |
| `make generate`, `make generate-check` | Regenerate code from `api/openapi.yaml`; fail if the committed output is stale. |
| `make web-verify` | Dashboard: generated-client check, lint, type check, tests, build. |
| `make verify-all` | Both gates: `verify` and `web-verify`. |
| `make up`, `make down` | The local stack with Docker Compose. |

## 16. Metrics

Prometheus metrics, registered by the package that owns them on a registry passed in by `cmd/sentinel`. The `chain`
label is the configured chain name. No label ever holds a URL, a hash, an address or anything else unbounded.

| Metric | Type | Labels |
|---|---|---|
| `sentinel_build_info` | gauge | `version`, `commit` |
| `sentinel_rpc_requests_total` | counter | `chain`, `provider`, `method`, `outcome` (`ok` or an error kind) |
| `sentinel_rpc_request_duration_seconds` | histogram | `chain`, `provider`, `method` |
| `sentinel_rpc_retries_total` | counter | `chain`, `method` |
| `sentinel_rpc_rate_limit_wait_seconds` | histogram | `chain`, `provider` |
| `sentinel_rpc_circuit_state` | gauge (0 closed, 1 half-open, 2 open) | `chain`, `provider` |
| `sentinel_rpc_circuit_transitions_total` | counter | `chain`, `provider`, `to` |
| `sentinel_rpc_provider_head_block` | gauge | `chain`, `provider` |
| `sentinel_rpc_provider_healthy` | gauge (0 or 1) | `chain`, `provider` |
| `sentinel_rpc_method_unavailable` | gauge (0 or 1) | `chain`, `provider`, `method` |
| `sentinel_chain_head_block`, `sentinel_chain_safe_block`, `sentinel_chain_finalized_block`, `sentinel_chain_verified_block` | gauge | `chain` |
| `sentinel_chain_head_timestamp_seconds` | gauge | `chain` |
| `sentinel_chain_status` | gauge (0 or 1) | `chain`, `status` |
| `sentinel_chain_observations_total` | counter | `chain`, `outcome` (`ok`, `stale`, `reorg`, `inconsistent`, `error`) |
| `sentinel_chain_reorgs_total` | counter | `chain` |
| `sentinel_chain_reorg_depth_blocks` | histogram | `chain` |
| `sentinel_chain_finality_violations_total` | counter | `chain` |
| `sentinel_ingest_next_block` | gauge | `chain` |
| `sentinel_ingest_lag_blocks`, `sentinel_ingest_lag_seconds` | gauge | `chain` |
| `sentinel_ingest_batches_total` | counter | `chain`, `source`, `outcome` |
| `sentinel_ingest_logs_total` | counter | `chain`, `source` |
| `sentinel_ingest_batch_duration_seconds` | histogram | `chain`, `source`, `stage` (`fetch`, `write`) |
| `sentinel_ingest_range_span_blocks` | gauge | `chain` |
| `sentinel_ingest_logs_orphaned_total` | counter | `chain` |
| `sentinel_ingest_backfill_blocks_remaining` | gauge | `chain` |
| `sentinel_reconcile_runs_total` | counter | `chain`, `outcome` |
| `sentinel_reconcile_logs_missing_total`, `sentinel_reconcile_logs_extra_total` | counter | `chain` |
| `sentinel_lease_held` | gauge (0 or 1) | `name` |
| `sentinel_lease_acquisitions_total`, `sentinel_lease_lost_total`, `sentinel_fenced_writes_total` | counter | `name` |
| `sentinel_outbox_pending`, `sentinel_outbox_oldest_pending_age_seconds` | gauge | `topic` |
| `sentinel_outbox_delivered_total`, `sentinel_outbox_retries_total`, `sentinel_outbox_buried_total` | counter | `topic` |
| `sentinel_incidents_open` | gauge | `kind`, `severity` |
| `sentinel_retention_deleted_rows_total` | counter | `table` |
| `sentinel_db_pool_acquired_connections`, `sentinel_db_pool_idle_connections`, `sentinel_db_pool_max_connections` | gauge | |

The gauges of a chain's position and status (`sentinel_chain_head_block` to `sentinel_chain_status`) come from a
collector in `internal/chain` that reads `chain_state` when it is scraped, so every process reports the committed
values, whichever process holds the chain's lease. `sentinel_chain_reorgs_total` and
`sentinel_chain_finality_violations_total` count detections by observations; the `reorgs` table is the record of
events. The depth histogram takes ordinary reorganisations only. An observation that ends because its context was
cancelled is not counted.

## 17. Configuration

Defaults for the parameters named in this document. Each is a field of the owning package's configuration struct.

| Parameter | Default | Meaning |
|---|---|---|
| `rpc.Timeout` | 10s | Per request. |
| `rpc.MaxAttempts` | 4 | Per call, across providers. |
| `rpc.BaseBackoff`, `rpc.MaxBackoff` | 200ms, 10s | Full-jitter backoff bounds. |
| `rpc.MaxRetryAfter` | 30s | Cap on a provider-requested delay. |
| `rpc.RatePerSecond`, `rpc.Burst` | 10, 20 | Token bucket per provider. |
| `rpc.MaxConcurrency` | 4 | In-flight requests per provider. |
| `rpc.FailureThreshold` | 5 | Consecutive provider faults that open the circuit. |
| `rpc.OpenFor`, `rpc.MaxOpenFor` | 30s, 5m | Circuit open time, doubling per consecutive trip. |
| `rpc.MaxHeadLag` | 30s | A provider whose head is older than the newest head seen by more than this is skipped. |
| `rpc.ProbeInterval` | 30s | Head probe of providers that are not otherwise in use. |
| `rpc.MaxBatch` | 10 | Calls per JSON-RPC batch; 1 disables batching for the provider. |
| `rpc.MaxRange` | none | Known `eth_getLogs` range limit of a provider; larger reads are refused locally. |
| `rpc.MethodFailureThreshold` | 5 | Consecutive failures of one method on one provider before it is marked unavailable. |
| `rpc.MethodCooldown`, `rpc.MaxMethodCooldown` | 10m, 6h | How long a method stays unavailable, doubling per repeat. |
| `rpc.HistoryFloorSlack` | 1,000 blocks | A refusal this close to the head is not a history limit. |
| `rpc.MaxResponseBytes` | 64 MiB | Response body limit. |
| `rpc.StatusWindow` | 5m | Window of the health statistics. |
| `chain.WalkBatchSize` | 64 | Stored blocks compared per request, at most, while looking for the ancestor of a reorganisation (6.3). |
| `ingest.PollInterval` | per chain | Delay between live cycles at the head; jittered by ±10%. |
| `ingest.InitialSpan`, `ingest.MaxSpan` | 2,000, 10,000 blocks | Range read size. |
| `ingest.MaxLogsPerBatch` | 5,000 | Above this the span shrinks. |
| `ingest.SpanMemory` | 10m | How long after a refused read the span stays at or below the last one that succeeded (7.6). |
| `ingest.BackfillWorkers` | 2 | Concurrent backfill segments per chain. |
| `ingest.BackfillSegment` | 100,000 blocks | Segment size. |
| `ingest.StaleObservations` | 3 | Stale observations before the pin is released. |
| `ingest.PoisonAttempts` | 5 | Counted failures on one range before the stream halts (7.3). |
| `ingest.HaltedRetryInterval` | 5m | How often a stream halted by a failing range tries it again. |
| `ingest.LiveLagBlocks` | per chain | Below this lag the chain is `live`. |
| `ingest.DegradedAfter`, `ingest.HeadStallAfter` | 1m, per chain | Status thresholds. |
| `ingest.ReconcileInterval` | 30s | Delay between reconciliation passes when there is nothing to do. |
| `coord.LeaseTTL` | 30s | Renewed every third of it. |
| `coord.StandbyInterval` | 5s | How often a process that does not hold a lease tries to acquire it; jittered by ±10%. |
| `coord.TxStatementTimeout` | 10s | Statement timeout inside a protected transaction. |
| `coord.OutboxVisibility` | 60s | How long a claimed message is hidden. |
| `coord.DeliveryTimeout` | 20s | A delivery is abandoned after this; at most half the visibility period. |
| `coord.OutboxMaxAttempts` | 10 | Before a message is buried. |
| `maintenance.OutboxRetention` | 7 days | Delivered messages. |
| `maintenance.ReconcileRunRetention` | 7 days | Reconciliation runs that matched. |
| `maintenance.OrphanedLogRetention` | 30 days | Raw logs that are no longer canonical. |
| `maintenance.RetentionBatch` | 5,000 rows | Deleted per transaction. |

## 18. Patterns and where they live

| Pattern | Where | Why it is needed here |
|---|---|---|
| At-least-once delivery | Range reads (7.3), outbox (9.2) | A crash between reading and recording is unavoidable; reading again is the only recovery that loses nothing. |
| Idempotency and de-duplication | `raw_logs` primary key, `LogSink` contract, outbox `(topic, key)` | Makes at-least-once safe. |
| Transactional outbox | 9.2 | An alert must be sent if and only if the incident committed; the alert target and the database cannot share a transaction. |
| Bounded parallelism | Backfill workers, provider concurrency limits, database pool (7.6) | Public endpoints and one PostgreSQL are the scarce resources. |
| Back-pressure | 7.6 | A slow provider or database must slow readers down, not grow a queue. |
| Rate limiting | Token bucket per provider (5.2) | Public endpoints ban clients that exceed their limits. |
| Exponential backoff with jitter | RPC retries (5.2), engine retries, outbox redelivery | Synchronised retries from several chains and processes would arrive as bursts. |
| Circuit breaker | Per provider (5.2) | Stops spending the request budget and latency on a provider that is down, and lets it recover. |
| Leases and fencing tokens | Per-chain ingestion, alert evaluator (9.1) | One reader per chain halves RPC load; the token makes hand-over safe when a holder stalls. |
| Chain-specific finality policy | 6.1 | Finality differs by chain by orders of magnitude and decides when data can be trusted. |
| Ordering and reconciliation | Order-insensitive projection (section 10), finality reconciliation (section 8) | Chains are read independently, so cross-chain order of arrival is arbitrary; reads at the head can be wrong. |
| Recovery from partial failure | Section 11 | Each chain, provider and process fails independently. |

Left out on purpose: a message broker (PostgreSQL already provides durable, transactional hand-off at this scale, and a
second stateful system would add failure modes without removing any), distributed consensus (a single PostgreSQL primary
is the arbiter), and exactly-once delivery to external systems (not achievable; at-least-once with idempotency keys is
what is offered and stated).
