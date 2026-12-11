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

Part two, the protocol: [19 Scope](#19-protocol-scope) · [20 Decoding](#20-decoding) ·
[21 Contracts and lanes](#21-contracts-and-lanes) · [22 Projection](#22-message-projection) ·
[23 State machine](#23-the-message-state-machine) · [24 Finality per chain](#24-finality-per-chain) ·
[25 Detection](#25-detection) · [26 Alert delivery](#26-alert-delivery) ·
[27 Execution details](#27-execution-details) · [28 API](#28-the-http-api) ·
[29 Configuration file](#29-the-configuration-file) ·
[30 Protocol metrics](#30-protocol-metrics) · [31 Simulated and live](#31-simulated-and-live-data) ·
[32 Local chains](#32-local-chains-the-simulator-and-live-mode) · [33 Benchmark](#33-the-benchmark)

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
| `cmd/simulator/` | Traffic generator for the local demonstration stack (32.2). |
| `internal/core/` | The contract: domain types, interfaces between packages, the error taxonomy. Imports only the standard library and pgx types. |
| `internal/store/` | Connection pool, transaction helper, PostgreSQL error classification. `internal/store/migrate` is the migration runner. |
| `internal/rpc/` | JSON-RPC client and the provider pool (section 5). Implements `core.ChainClient`, `core.Pinner`, `core.ProviderReporter`. Owns table `provider_status`. |
| `internal/chain/` | Finality policy, chain observation, the stored block window (section 6). Implements `core.ChainView`, `core.BlockWindow`, `core.BlockWindowWriter`. Owns tables `blocks`, `chain_state`. |
| `internal/ingest/` | The ingestion engine, the finality reconciler and the resume operation (sections 7 and 8). Owns tables `raw_logs`, `ingest_cursors`, `reorgs`, `reconciliation_runs`. |
| `internal/coord/` | Leases with fencing tokens and the transactional outbox (section 9). Implements `core.LeaseManager`, `core.Outbox`. Owns tables `leases`, `outbox`. |
| `internal/incident/` | Incident store. Implements `core.IncidentStore`. Owns table `incidents`. |
| `internal/maintenance/` | The retention job (9.4). Owns no table; calls the owning packages. |
| `internal/testkit/` | Test support: fake clock, scripted fake chain, per-test database. `internal/testkit/rpcserver` serves the fake chain over JSON-RPC; `internal/testkit/faultproxy` is a TCP proxy that can cut connections. Never imported by non-test code. |
| `internal/ccip/` | Decoding of CCIP events and of the view calls the registry makes (section 20). Pure functions that import only `core`. `internal/ccip/synth` builds synthetic events for tests and the benchmark. |
| `internal/registry/` | Contract discovery and lane status (section 21). Owns tables `contracts`, `lane_contracts`. |
| `internal/lifecycle/` | The message projector: implements `core.LogSink` (section 22), the fold, execution details (section 27), retention of its own rows. Owns tables `message_sends`, `message_executions`, `commit_roots`, `messages`, `lanes`, `decode_failures`. |
| `internal/alert/` | The evaluator and alert delivery (sections 25 and 26). Owns no table: it uses incidents and the outbox through `core`. |
| `internal/api/` | The HTTP API and the event stream (section 28). Reads every table, writes none. |
| `internal/config/` | The configuration file and the chain presets (section 29). The only package that reads the environment. |
| `internal/sim/` | Drives the simulator contracts (32.2). Imported only by `cmd/simulator` and by tests. |
| `contracts/` | Foundry project with the simulator contracts (32.1). |
| `bench/` | The benchmark and the generator of its report (section 33). |
| `config/` | Example configuration files. |
| `db/migrations/` | Forward-only SQL migrations, embedded into the binary by `db/embed.go`. |
| `api/openapi.yaml` | The HTTP API. Server and client types are generated from it. |
| `web/` | The dashboard (React, TypeScript). |
| `deploy/` | Compose file, Prometheus and Grafana configuration. |
| `docs/` | This specification, decision records, research notes. |

Dependency direction: `core` imports nothing of ours; every other package may import `core`, `store` and the pure
library `ccip`; packages at the same level do not import each other, they meet through `core` interfaces and are
connected in `cmd/sentinel`. Only a table's owner writes it. A package that needs to read another package's table
(the API, the alert evaluator) keeps its read-only query with itself and tests it against the real schema.

Each package takes its configuration as a plain Go struct with a `Validate` method and documented defaults. Mapping the
YAML configuration file onto those structs is the job of `cmd/sentinel` and `internal/config`.

## 4. Process model

There is one binary, `sentinel`, with subcommands: `version`, `migrate up|status`, `config check`, `run`,
`chain inspect`, `chain resume` and `decode retry`. `run` starts the roles named by `--roles` (default: all): `indexer`
(contract discovery, chain engines, reconcilers and the retention job), `alerts` (detectors and delivery), `api`.
`chain inspect` and `chain resume` are the operator commands for a chain that halted on a finality violation (7.7);
`decode retry` decodes quarantined logs again (20.7). Every process serves liveness, readiness and `/metrics` on its
HTTP listener; the `/api/v1` operations are served by the `api` role.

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

A call that is not pinned and has no provider to go to, none of them merely paused, fails with `ErrNoProvider`. Its
kind says whether waiting can help. When every provider is ruled out by a standing refusal of its own (it is disabled,
the method or the tag is unavailable there, or the request lies at or below its history floor), the kind is
`KindUnsupported`: no provider of the chain serves this request, and trying again would repeat the answer. When at
least one provider is out for a reason that passes by itself, such as an open circuit, the kind is `KindTransient`.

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
  that matters (section 24 lists the policy of each chain).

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
  block at first start) and follows the head indefinitely. `next_block` is the first block not yet ingested. The block
  time of its first block is kept with the cursor (`from_block_time`): it is where the service's knowledge of the
  chain begins (25.1). `from_block` is the configured start and stays that when the cursor jumps ahead of a backlog.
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
its own locks in one pass after the engine's (22.4). No transaction of the engine calls it twice.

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

A chain's `core.LogFilter` is the set of contract addresses and event signatures to index. It is given to the engine
each time it starts running under a newly acquired lease, and it comes from contract discovery (21.2); when discovery
changes it, the engine is stopped and started again with the new one. The filter's fingerprint is stored with the live
cursor. When the filter an engine is started with differs from the stored one:

- addresses or signatures were only removed: store the new filter, nothing else;
- otherwise: in one transaction store the new filter on the live cursor and create backfill streams over
  `[live.from_block, live.next_block - 1]`, with a filter of just the added addresses when the signatures are
  unchanged, and the whole new filter when they are not.

Backfill reads only final blocks, so the logs of a newly added address in blocks that are not yet final are picked up
as those blocks become final. This is the one situation in which a log is knowingly discovered late, it lasts for one
finality delay after the filter changed, and it is documented as a limitation.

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
`degraded` when no observation has succeeded for `DegradedAfter` or the head has not advanced for `HeadStallAfter`
(zero turns that check off), and `halted` while the live stream is halted. It is `unknown`, with the reason, before
the first position is recorded and while the chain's first contract discovery has not succeeded (21.2).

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
| Event rows of messages that are not canonical (22.6) | `OrphanedLogRetention` |

Everything else is kept: reorganisations, incidents, buried messages, and reconciliation runs that repaired something or
were inconclusive are the record of what went wrong. Each owning package exposes the delete for its own table as a
function that runs in the caller's transaction and takes the cutoff time and the batch limit, for example
`coord.PruneOutbox(ctx, tx, cutoff, limit) (deleted int, err error)`; likewise `ingest.PruneReconciliationRuns`,
`ingest.PruneOrphanedLogs` and `lifecycle.PruneOrphaned`. `internal/maintenance` schedules them, each call in a
transaction of its own that begins with `CheckFence` on the retention lease. Event rows are pruned before the raw logs
of the same age.

## 10. Projection seam

`core.LogSink` is the boundary between this foundation and everything that understands CCIP. It has one method,
`Project`, which the engine calls once in every transaction that changes what is known about a chain, with a
`core.Change`: the blocks that stopped being canonical, the canonical logs of the range just stored, and the position
just recorded (head, safe and finalized block). Any of the three can be absent. The call happens inside the
transaction in which the engine records the same facts. The sink's obligations (idempotent, order-insensitive across
chains, reversible, no side effects outside the transaction) are stated on the interface; section 22 says how the
message projector meets them.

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
| A log of an indexed contract does not decode | The log is quarantined with an incident; the rest of the batch is processed; it is decoded again when the decoder changes. | The raw log is stored; nothing derived from it is guessed (20.7). |
| The sink fails for another reason | The stream halts with an incident after `PoisonAttempts`, and tries the range again at a slow interval. | Never skipped (7.3); resumes by itself once the cause is gone (7.7). |
| A contract's status cannot be read | The lane's status is unknown, with the reason; rules that depend on it neither fire nor clear. | Unknown is never read as healthy (21.3, 25.2). |
| The API's listening connection drops, or a client reads too slowly | Hints are lost; affected clients are told to fetch again. | The stream carries hints, never data (28.6). |
| An alert webhook is down | Deliveries are retried with backoff and buried after `OutboxMaxAttempts`; other channels are unaffected. | One outbox topic per channel (section 26). |
| A provider serves a chain that contradicts a final block | A second provider is asked. If it confirms the record, the first is set aside and nothing halts; otherwise the chain halts for an operator. | 7.4, 7.7. |
| A provider cannot serve one method | The method is marked unavailable on that provider for a cooldown; requests for it go elsewhere, and the provider is not pinned when the method is one that following the chain needs. | 5.2. |
| A provider serves no history below some depth | The depth is remembered as that provider's history floor. It stays pinnable for the blocks above; a read at or below the floor goes to another provider, and fails as unsupported when no provider serves it. | 5.2. |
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
| `registry.RefreshInterval` | 10m | Contract discovery is repeated (21.1). |
| `registry.StatusInterval` | 60s | Lane status is read (21.3). |
| `lifecycle.MaxObservationGap` | 30s | A fact gets a time only when the position before it is at most this old (22.3). |
| `lifecycle.EnrichAttempts` | 5 | Tries to fetch the transaction of an execution (section 27). |
| `ExpectedFinality`, `FinalityStallAfter` | per chain | Section 24. |
| `alert.EvaluateInterval` | 30s | Between evaluations of the rules (25.2). |
| `alert.DelayedAfter`, `alert.StalledAfter` | 15m, 2h | Per lane (25.1). |
| `alert.FailedLookback` | 24h | `executions_failed` looks at attempts younger than this. |
| `alert.CommitExecutionBudget`, `alert.CommitLookback` | 1h, 7 days | `commit_unexecuted` (25.4). |
| `alert.EvidenceLimit` | 20 | Message ids listed in an incident. |
| `alert.ScanLimit` | 10,000 | Messages a rule examines per lane and evaluation. |
| `api.QueryTimeout` | 5s | Per request. |
| `api.FlagScanLimit` | 10,000 | Candidates examined for a flag filter or a flag count (28.2). |
| `api.StreamCoalesce` | 500ms | Hints for one object within this time are sent once (28.6). |
| `api.StreamMaxClients` | 200 | Open event streams per process. |

## 18. Patterns and where they live

| Pattern | Where | Why it is needed here |
|---|---|---|
| At-least-once delivery | Range reads (7.3), outbox (9.2) | A crash between reading and recording is unavoidable; reading again is the only recovery that loses nothing. |
| Idempotency and de-duplication | `raw_logs` primary key, `LogSink` contract, event rows keyed by the identity of their log (22.1), outbox `(topic, key)`, idempotency keys on webhooks (section 26) | Makes at-least-once safe. |
| Transactional outbox | 9.2 | An alert must be sent if and only if the incident committed; the alert target and the database cannot share a transaction. |
| Bounded parallelism | Backfill workers, provider concurrency limits, database pool (7.6) | Public endpoints and one PostgreSQL are the scarce resources. |
| Back-pressure | 7.6 | A slow provider or database must slow readers down, not grow a queue. |
| Rate limiting | Token bucket per provider (5.2) | Public endpoints ban clients that exceed their limits. |
| Exponential backoff with jitter | RPC retries (5.2), engine retries, outbox redelivery | Synchronised retries from several chains and processes would arrive as bursts. |
| Circuit breaker | Per provider (5.2) | Stops spending the request budget and latency on a provider that is down, and lets it recover. |
| Leases and fencing tokens | Per-chain ingestion, alert evaluator (9.1) | One reader per chain halves RPC load; the token makes hand-over safe when a holder stalls. |
| Chain-specific finality policy | 6.1 | Finality differs by chain by orders of magnitude and decides when data can be trusted. |
| Ordering and reconciliation | Order-insensitive projection (sections 10 and 22), finality reconciliation (section 8) | Chains are read independently, so cross-chain order of arrival is arbitrary; reads at the head can be wrong. |
| Recovery from partial failure | Section 11 | Each chain, provider and process fails independently. |

Left out on purpose: a message broker (PostgreSQL already provides durable, transactional hand-off at this scale, and a
second stateful system would add failure modes without removing any), distributed consensus (a single PostgreSQL primary
is the arbiter), and exactly-once delivery to external systems (not achievable; at-least-once with idempotency keys is
what is offered and stated).

# Part two: the protocol

Sections 1 to 18 know nothing about CCIP: they deliver canonical logs, exactly once in effect, to a `core.LogSink`.
Sections 19 to 33 say which logs are indexed, what they mean, and what the service concludes from them. Every protocol
fact used here is cited in `docs/research/`; where the cited source is a contract, the wire formats were checked
against real transactions, which are kept as golden fixtures in `fixtures/golden/`.

## 19. Protocol scope

**Versions.** The contract version decides what can be observed, so everything in this part is stated per version.

| Version | Where it runs (`docs/research/official-docs.md`) | Support |
|---|---|---|
| CCIP 2.0 | Every lane between two EVM chains among the mainnets this project is configured for. One OnRamp and one OffRamp per chain serve all of that chain's lanes. | Indexed: sends and executions. |
| CCIP 1.6 | Lanes between an EVM chain and a non-EVM chain (Solana, Aptos, TON). The service reads only the EVM side. | Indexed: sends, commit reports and executions, whichever of them happen on an indexed chain. |
| CCIP 1.5 and earlier | A small and shrinking set of lanes. | Not indexed. A ramp of such a version is recorded as unsupported and raises an incident (section 21). |

**What can be seen.** Five event types carry everything the service knows about a message (section 20).

| Stage | 2.0 | 1.6 |
|---|---|---|
| Sent | `CCIPMessageSent` on the source OnRamp | `CCIPMessageSent` on the source OnRamp |
| Source finality reached | Not an event. Inferred from the position of the source chain (22.3). | Same. |
| Committed | Does not exist. | `CommitReportAccepted` on the destination OffRamp: a Merkle root over a range of sequence numbers. |
| Verified | Happens off-chain, at the verifiers the message names. It leaves nothing on either chain before execution; the proofs appear in the calldata of the execution. **Not observable.** | Covered by the commit. |
| Executed | `ExecutionStateChanged` on the destination OffRamp: success or failure, each attempt. | Same event, older layout. |

The service therefore never reports a 2.0 message as "verified" or "waiting for verification" as a fact. Between source
finality and execution it knows only that no execution has been seen yet, and says so.

**Sides.** A message has a source chain and a destination chain, and the service may index one or both.

- Both indexed: the full lifecycle.
- Source only (the destination is a non-EVM chain or is not configured): the message is tracked up to source finality
  and labelled as having an unobserved destination. It is never called delayed or stalled, because nothing the service
  reads could show its execution.
- Destination only (the send happened on a chain that is not indexed, or before the first indexed block): the message
  appears when its execution is seen, with the fields the execution event carries and no sender, receiver or payload.

**Out of scope, deliberately.** Token pool events and rate-limiter state, fee and price updates, the contents of
commit-report price updates, configuration-change events (configuration is read through view calls, section 21),
`MessageExecuted` on the Router (absent on token-only 2.0 executions, so not a usable signal), the `Transmitted` event
of the 1.6 OffRamp (the calldata of the execution says more, section 27), and anything that needs an archive node or a
trace API.

## 20. Decoding

`internal/ccip` turns a raw log into a typed event. It is a library of pure functions: no I/O, no clock, no
configuration. Any package may import it. It also builds the call data and decodes the return data of the view
functions of section 21. Event and function layouts are written out by hand and verified against the golden fixtures
(ADR 0009); nothing is copied or generated from the upstream contracts.

### 20.1 Events

`ccip.Decode(log core.Log) (ccip.Event, error)` dispatches on the first topic. A first topic that is not in this table
gives `ccip.ErrNotCCIP`, and the caller skips the log.

| Event | Version | Emitter | topic0 | Indexed |
|---|---|---|---|---|
| `CCIPMessageSent` | 2.0 | OnRamp | `0x371bc2ff0a006f4ef863b1d27a065d4e9f938b6d883eb154572b4aea593b32cc` | destChainSelector, sender, messageId |
| `ExecutionStateChanged` | 2.0 | OffRamp | `0x8c324ce1367b83031769f6a813e3bb4c117aba2185789d66b98b791405be6df2` | sourceChainSelector, messageNumber, messageId |
| `CCIPMessageSent` | 1.6 | OnRamp | `0x192442a2b2adb6a7948f097023cb6b57d29d3a7a5dd33e6666d33c39cc456f32` | destChainSelector, sequenceNumber |
| `CommitReportAccepted` | 1.6 | OffRamp | `0xb967c9b9e1b7af9a61ca71ff00e9f5b89ec6f2e268de8dacf12f0de8e51f3e47` | none |
| `ExecutionStateChanged` | 1.6 | OffRamp | `0x05665fe9ad095383d018353f4cbcba77e84db27dd215081bbf7cdf9ae6fbe48b` | sourceChainSelector, sequenceNumber, messageId |

The signatures, and the layout of the data of each event, are in `fixtures/golden/abi.json` and
`docs/research/chainlink-ccip.md` section 3. The version is a property of the event, not of what the registry believes
about the contract: the first topic is the hash of the full signature, so it determines the layout.

The decoder produces three kinds of event.

**Send** (`ccip.Send`): version, message id, source selector, destination selector, sequence number, sender,
receiver, fee token, fee amount, the requested finality (20.3), token transfers, the length of the payload, and
whether the message body could be decoded.

**Execution** (`ccip.Execution`): version, message id, source selector, sequence number, state, return data; for 1.6
also the message hash (the Merkle leaf, which is not the message id) and the gas used.

**Commit report** (`ccip.CommitReport`): the Merkle roots, each with source selector, OnRamp address as emitted,
first and last sequence number (both inclusive), the root, and whether it was in the blessed list. The index of a root
counts the blessed list first, then the unblessed one. Price updates are not decoded. A report without roots is a
valid event with no roots; three of the four commit fixtures are of that kind.

### 20.2 A 2.0 send

Topics: destination selector, sender, message id. Data: `(address feeToken, uint256 tokenAmountBeforeTokenPoolFees,
bytes encodedMessage, Receipt[] receipts, bytes[] verifierBlobs)` with `Receipt = (address issuer, uint32
destGasLimit, uint32 destBytesOverhead, uint256 feeTokenAmount, bytes extraArgs)`.

`encodedMessage` is the packed message, big-endian and without padding:

| Bytes | Field |
|---|---|
| 1 | version, must be 1 |
| 8, 8, 8 | source selector, destination selector, message number |
| 4, 4 | execution gas limit, gas limit of the receiver callback |
| 4 | requested finality (20.3) |
| 32 | hash of the verifier and executor addresses |
| 1 + n | OnRamp address: `abi.encode(address)`, 32 bytes on an EVM source |
| 1 + n | OffRamp address in the destination's own encoding (20 bytes for EVM) |
| 1 + n | sender: `abi.encode(address)`, 32 bytes on an EVM source |
| 1 + n | receiver in the destination's own encoding |
| 2 + n | destination blob |
| 2 + n | token transfer: empty, or one transfer |
| 2 + n | payload |

A token transfer is: version (1 byte, must be 1), amount (32), then source pool (1 + n, `abi.encode(address)`), source
token (1 + n, likewise), destination token (1 + n), token receiver (1 + n), extra data (2 + n). Every length prefix
must stay inside the buffer, and the last field must end exactly at its end.

Checks, each of which fails the decode:

1. `keccak256(encodedMessage)` equals the message id in the topics.
2. The destination selector in the message equals the one in the topics.
3. The sender in the message is 32 bytes and equals the sender in the topics, left-padded.
4. The OnRamp address in the message is 32 bytes and equals the address that emitted the log, left-padded.
5. The token transfer, when present, has version 1 and consumes its field exactly.

A version byte other than 1 is not a failure: a later message format under the same event is to be expected. Check 1
still applies. Such a send is returned with what the topics and the rest of the data give (message id, destination
selector, sender, fee) and `BodyDecoded = false`; it has no sequence number, receiver or requested finality, and is
treated as having asked for finality.

Derived fields:

- **Sender** is the caller of the Router's `ccipSend`. It may be a contract, and need not be the account that signed
  the transaction.
- **Fee**: the sum of `feeTokenAmount` over the receipts, in the smallest unit of `feeToken`. It is what the OnRamp
  charged, and a lower bound on what the sender paid (`docs/research/message-semantics.md` 1.1). `feeToken` is never
  the zero address: a payment in the native coin shows the wrapped token.
- **Token transfer**: the amount in the message is the amount for the destination, after any pool fee;
  `tokenAmountBeforeTokenPoolFees` is what the sender asked to move. Both are kept.
- **Sequence number** is the message number. It is unique per OnRamp and destination, and only below finality; nothing
  keys on it.

### 20.3 Requested finality

The four bytes read as a big-endian integer `f`:

| `f` | Mode | Meaning |
|---|---|---|
| `0x00000000` | `finalized` | wait for the block to be final; the default |
| `0x00010000` | `safe` | wait for the `safe` block |
| `0x00000001` to `0x0000ffff` | `depth` | wait for that many blocks on top |
| anything else | `finalized` | unassigned flag bits; CCIP's verifier falls back to finality, and so does the service |

The raw bytes are kept beside the mode. Every 1.6 send has mode `finalized`.

### 20.4 A 2.0 execution

Topics: source selector, message number, message id. Data: `(uint8 state, bytes returnData)`. The state must be 2
(success) or 3 (failure); the contract emits no other. The return data is at most 132 bytes and is an error of the
OffRamp, not the receiver's own revert data (`docs/research/message-semantics.md` section 2).

A message has at most one failure event and at most one success event on one fork: a retry of a failed message that
fails again reverts and leaves no log, and so does every attempt that is refused before execution (a curse, a disabled
lane, too little gas). The absence of an event therefore never shows that nobody tried.

### 20.5 The 1.6 events

**Send.** Topics: destination selector, sequence number. Data: one `EVM2AnyRampMessage`: a header `(bytes32
messageId, uint64 sourceChainSelector, uint64 destChainSelector, uint64 sequenceNumber, uint64 nonce)`, then `address
sender, bytes data, bytes receiver, bytes extraArgs, address feeToken, uint256 feeTokenAmount, uint256 feeValueJuels`,
and `tokenAmounts` as `(address sourcePoolAddress, bytes destTokenAddress, bytes extraData, uint256 amount, bytes
destExecData)[]`. The destination selector and the sequence number in the header must equal the topics. The message id
is taken from the header. It is not recomputed: its preimage depends on the destination chain family, and the service
has no use for a second opinion that it could only form for EVM destinations. The receiver is kept as emitted, in the
destination's encoding. A 1.6 send does not name the source token, only the pool.

**Commit report.** No indexed topics. Data: `(MerkleRoot[] blessed, MerkleRoot[] unblessed, PriceUpdates)` with
`MerkleRoot = (uint64 sourceChainSelector, bytes onRampAddress, uint64 minSeqNr, uint64 maxSeqNr, bytes32
merkleRoot)`. `minSeqNr <= maxSeqNr` must hold for each root.

**Execution.** Topics: source selector, sequence number, message id. Data: `(bytes32 messageHash, uint8 state, bytes
returnData, uint256 gasUsed)`. The state must be 2 or 3.

### 20.6 Strictness

Decoding is strict, because every value becomes a row that other conclusions are drawn from.

- The number of topics must be the event's. An indexed `uint64` or `address` must have zero bytes above its width.
- Every ABI offset and length must lie inside the data. A `uint64`, `uint32`, `uint8`, `bool` or `address` word must
  have zero bytes above its width.
- Sequence numbers above `2^63 - 1` are refused: they are stored as signed 64-bit integers, and no lane will reach
  them.
- No input makes the decoder panic, read outside the log, or allocate more than a small multiple of the log's size.
  This is a fuzz target.

A decode that fails returns a `*ccip.DecodeError` with one of these reasons. The reason is also the `reason` column of
the quarantine (20.7) and the label of its metric.

| Reason | Meaning |
|---|---|
| `topics` | Wrong number of topics, or an indexed value with bytes above its width. |
| `layout` | An offset, a length or a word of the data lies outside it or has bytes above its width; a packed field runs past the buffer or leaves bytes over. |
| `message_id` | 2.0: the hash of the encoded message is not the message id in the topics. |
| `mismatch` | A field of the data disagrees with the topics or with the emitting contract (20.2 checks 2 to 4; the 1.6 header). |
| `value` | A value the contract cannot emit or the service does not store: an execution state other than 2 or 3, a sequence number above `2^63 - 1`, `minSeqNr > maxSeqNr`, a token transfer of unknown version. |
| `chain_selector` | Set by the projector, not the decoder: the send names another source chain than the one it was read from (22.1). |

### 20.7 Logs that cannot be decoded

A log from an indexed contract that fails to decode is a fact about the service, not about the chain: the decoder has
a defect, or a contract was added to the configuration that is not what it was taken for. Halting the chain for it
(the fate of a range the sink cannot process, 7.3) would stop every lane on the chain for one bad log, although the
raw log is safely stored. The projector therefore **quarantines** it:

- it writes a row to `decode_failures` (the log's identity, contract, first topic, the reason, and
  `ccip.DecoderVersion`), in the same transaction;
- it opens or refreshes the incident `decode_failures` for the chain, with the number of quarantined logs and the
  identities of the first few;
- it counts the log in `sentinel_ccip_decode_failures_total`, and carries on with the rest of the batch.

The same applies to a decoded send whose source selector is not the selector configured for the chain it was read
from.

A quarantined log is decoded again when there is reason to expect a different result: at the start of each run of a
chain's engine, for rows written by a different `ccip.DecoderVersion`, and on the operator's command `sentinel decode
retry --chain <name>`, for all rows. `lifecycle.RetryQuarantined` does it in transactions that begin with
`CheckFence`, at most `RetentionBatch` logs each: a log that now decodes is projected exactly as if it had just
arrived (22.4) and its row is deleted; one that still fails is stamped with the current version. The
quarantine holds canonical logs only: a row goes when its block is reverted (22.4 step 1). The incident resolves when
the chain has no quarantined log left.

`ccip.DecoderVersion` is a constant that changes with every change to decoding behaviour.

Errors of any other kind (the database, a violated invariant in the projector itself) still fail the call and are
handled by 7.3.

### 20.8 Tests

Every fixture under `fixtures/golden/` is decoded and compared field by field with its `decoded` and `packedMessage`
members. The fixtures hold no view-call results, so the view-call encoders and decoders of section 21 are tested
against return data assembled word by word in the test, and end to end against the contracts of the local harness
(section 32). The fuzz targets run in `make verify` on their seed corpus.

## 21. Contracts and lanes

The service has to know which contracts to listen to. An operator configures one address per chain, the Router, and
`internal/registry` finds the rest by asking the contracts themselves.

### 21.1 Discovery

Discovery runs under the chain's lease, before the engine starts and then every `registry.RefreshInterval`. All of its
view calls go to one pinned provider and are made at one block, that provider's latest, so that they describe a single
state of the chain.

1. `Router.typeAndVersion()`. The type must be `Router`.
2. `Router.getOffRamps()` gives pairs of source selector and OffRamp. Several OffRamps can serve one source.
3. `Router.getOnRamp(selector)` for every candidate destination: the **watched selectors** (the selectors of the other
   configured chains and the chain's configured `remoteSelectors`) and every source selector that step 2 returned,
   since lanes usually exist in both directions. The zero address means that there is no lane.
4. `typeAndVersion()` of every ramp found, parsed as `<Type> <major>.<minor>.<patch>[-suffix]`:

   | Type and version | Result |
   |---|---|
   | `OnRamp 1.6.x`, `OffRamp 1.6.x` | supported, family 1.6 (a deployed 1.6 ramp may report `1.6.0` or `1.6.2-dev`) |
   | `OnRamp 2.0.x`, `OffRamp 2.0.x` | supported, family 2.0 |
   | anything else, a revert, or an answer that does not parse | unsupported |

5. `getStaticConfig()` of every supported ramp. Its first field, the ramp's own chain selector, must equal the selector
   configured for the chain; otherwise the ramp is unsupported, because the configuration and the chain disagree about
   which chain this is. The field `rmnRemote` is kept: it is the contract this ramp asks about curses (21.3).

The result is stored in `contracts` (one row per address: role, family, the reported type and version, `rmnRemote`)
and `lane_contracts` (one row per chain, role, remote selector and address). A pair the Router no longer returns is
marked inactive and kept. An unsupported contract is recorded as such, is not indexed, and opens the incident
`unsupported_contract`, which resolves when a later discovery no longer finds it. Ramps of CCIP 1.5 and earlier are
the expected case.

An operator can add ramps by hand (`extraContracts`, each with its role and family) for a ramp the Router no longer
names. They are treated as discovered, except that steps 4 and 5 only warn.

### 21.2 The filter

A chain's log filter is the addresses of all supported ramps ever recorded for it, active or not, with the five topics
of 20.1. Addresses are never removed: an execution can still arrive on an OffRamp after the Router stopped naming it.

When a discovery changes the set, the chain's engine is restarted with the new filter, and 7.5 back-fills the history
of the new addresses. Until a newly deployed ramp is discovered its logs are not read live; they arrive with that
back-fill, at most `RefreshInterval` plus one finality delay late.

If the first discovery of a chain fails, the chain does not start: its status stays `unknown` with the reason, and
discovery is retried with backoff. If a later discovery fails, the stored set stays in use.

### 21.3 Lane status

Every `registry.StatusInterval` the registry reads, at the pinned provider's latest block, for each active pair whose
remote selector is watched (21.1 step 3). Pairs with other chains are listed without a status: reading it for every
lane of a large chain would cost hundreds of calls a minute, which public endpoints do not grant.

| Side | Enabled | Cursed |
|---|---|---|
| OnRamp, remote = destination `D` | `getDestChainConfig(D)`: the `router` field is not the zero address (1.6: the third of three values; 2.0: the first field of the struct) | `isCursed(bytes16(uint128(D)))` at the ramp's `rmnRemote` |
| OffRamp, remote = source `S` | `getSourceChainConfig(S)`: `isEnabled` is true, and for 2.0 the `onRamps` list is not empty | `isCursed(bytes16(uint128(S)))` at the ramp's `rmnRemote` |

and once per distinct `rmnRemote`, `isCursed()`, which is true under a global curse. For 1.6 OffRamps it also reads
`getDynamicConfig()` and keeps `permissionLessExecutionThresholdSeconds` (25.1).

The answers are stored on the `lane_contracts` row with the block they were read at. They are **inferred** facts in
the sense of section 1: read from the chain, but true only as of that block. An answer that could not be obtained
(the call reverted, the contract behind an RMN proxy is of a kind that does not have the function, no provider) is
stored as unknown, with the reason, and is never read as "enabled" or "not cursed".

The curse is asked of the contract the ramp itself asks, not of the Router's `getArmProxy()`: the two are normally
the same proxy, but the ramp's own reference is the one that decides whether it reverts
(`docs/research/contract-views.md` 4.4). `isCursed(bytes16)` is true for every subject under a global curse, which is
why the global answer is read separately.

What a curse looks like otherwise depends on the version. A cursed 2.0 lane shows nothing in ramp logs: sends and
executions revert. A cursed 1.6 lane shows reverted commits and executions that succeed while skipping the cursed
source. In both cases messages simply stop moving, which is why the status is read from the contracts.

### 21.4 Lanes

A lane is a pair of selectors, written `<source>-<destination>` in decimal. The API's list of lanes is the union of the
pairs in `lane_contracts` and the rows of `lanes`, which holds every pair an event was stored for (22.4). A lane's version is that of its
ramps, and of its messages when no ramp is known. A lane can have an OnRamp side, an OffRamp side or both, according
to which of its chains are indexed.

## 22. Message projection

`internal/lifecycle` implements `core.LogSink`. It turns the events of section 20 into two kinds of rows: **event
rows**, which record what was seen on a chain, and one **summary row** per message, which is computed from them.

### 22.1 Event rows

Tables `message_sends`, `message_executions` and `commit_roots` hold one row per decoded log; `commit_roots` holds one
per Merkle root, because one log carries several. The primary key is the identity of the raw log, `(chain_id,
block_hash, log_index)`, plus the index of the root within its log. A row therefore exists once per fork on which the
event was seen, and storing the same log twice changes nothing. The rows of a chain are written only by transactions of
that chain's engine, and by the retention job.

Besides the decoded fields (section 20) every event row has:

- `canonical` and `orphaned_at`, with the meaning they have on `raw_logs`;
- `final` and `final_at`: the block is at or below the chain's recorded finalized block (22.3);
- on sends only, `ready` and `ready_at`: the finality the message asked for has been reached (22.3). The row also
  keeps which condition was met (`ready_by`: `finalized`, `safe` or `depth`) and the recorded block that met it
  (`ready_block_number`). A send that is final is ready, and the table refuses a row that says otherwise;
- `observed_at` and `observed_source`: the time of the transaction that first stored the row, and whether it came from
  the live stream, a backfill or a repair;
- the selector of the chain it was emitted on (`source_selector` on sends, `dest_selector` on executions and roots),
  taken from the chain's configuration, so that rows of different chains can be matched without a join.

A send whose `source_selector` field does not equal the selector configured for the chain it was read from is
quarantined like a log that does not decode (20.7): either the configuration or the contract is not what it claims to
be.

### 22.2 The summary row

Table `messages` has one row per message id. It is what the API lists, filters and sorts, and every column of it,
apart from the two times that say when the row was created and last written, is a function of the message's event rows
and of nothing else: `lifecycle.Fold` is a pure function from the event rows of
one message to its summary. It reads no clock, no configuration and no database. That is the property the rest of this
section relies on, and the one the tests attack: for any set of event rows, any order of arrival, any split into
transactions and any number of repetitions produce the same summary.

`Fold` takes every event row of the message, canonical or not, and the canonical commit roots that cover it (22.5).
It is exported with plain Go inputs and outputs so that it can be tested, and fuzzed, without a database.

1. No rows: there is no summary (the row is deleted).
2. No canonical row: state `orphaned`. So that what was seen on the abandoned fork can still be shown, the other
   fields are computed as in 3 from the rows that were orphaned last: the send with the greatest `orphaned_at` (among
   equals, the last by block number and log index), and the executions that share the greatest `orphaned_at` among
   the executions. There is no commit root, and `reorged` is true.
3. Otherwise the canonical rows decide:
   - **The send.** The canonical send, if there is one. Should there be more than one (which the protocol rules out,
     because the message id commits to the source chain, the OnRamp and the sequence number), the first by `(chain_id,
     block_number, log_index)` is used and the summary carries the anomaly `duplicate_send`.
   - **Executions.** Canonical execution rows that agree with the send on the source selector and whose chain is the
     send's destination. A row that disagrees does not count and adds the anomaly `selector_mismatch`: a genuine
     OffRamp cannot produce it, because the message id commits to both selectors. Without a send every canonical
     execution counts. The attempts are ordered by `(block_number, log_index)`. The **deciding execution** is the
     first success, or else the last failure. More than one success adds the anomaly `multiple_success`.
   - **The commit root** (1.6). The first canonical root covering the message, by `(block_number, log_index,
     root_index)`.
   - **The state**, by the precedence in section 23.
   - `reorged` is true when the message has at least one row that is not canonical.

The summary stores, for each of the send, the root and the deciding execution: the chain, the block number and hash,
the log index, the transaction hash and the block time. It stores the facts of 22.3 copied from those rows (whether
each of the three is final, whether the send is ready, and when the service saw it become ready), the number of
attempts and of failed attempts, the times of the first and the last attempt, and `ordering_time`: the block time of
the send, or of the first attempt when the send was not observed. Lists are ordered by `(ordering_time, message_id)`.

Latencies are not stored. They are differences between stored times and are computed where they are shown (28.3
and 28.4).

### 22.3 Facts that depend on how far a chain has come

Two facts about an event are not carried by any log. They follow from the position of the chain, which the engine
reports in `Change.Advance` and, for logs read below the finalized block, in the batch.

**Final.** An event is final when its block number is at or below the finalized block recorded for its chain under
the chain's finality policy (6.1, section 24).

**Ready.** A send is ready when the source-side condition its message asked for holds. This is the earliest moment at
which CCIP's off-chain components may act on the message.

| Requested finality (20.3) | Ready when |
|---|---|
| Finalized (the default, and every 1.6 message) | the send is final |
| Safe | the recorded safe block is at or above the send's block, or the send is final. On a chain without a safe tag: the send is final. |
| A depth of `N` blocks | the recorded head is at least `N` blocks above the send's block (`head - block >= N`), or the send is final |

These are the conditions CCIP's own verifier applies (`docs/research/message-semantics.md` section 3). One thing it does
in addition is not modelled: after a reorganisation it waits for full finality for the sequence numbers the
reorganisation touched, whatever those messages asked for. A message sent with a depth on a lane that has just been
reorganised can therefore be reported ready earlier than CCIP treats it so.

Both facts carry a time, and the time is honest about what the service saw. It is the service's clock at the moment
the fact was recorded (`Change.At`), and it is recorded only when the service watched the fact become true:

- the row was stored by an earlier transaction, so the service has seen it while the fact did not hold, and
- the position before this one was recorded at most `lifecycle.MaxObservationGap` earlier
  (`ChainAdvance.PreviousObservedAt`).

In every other case the fact is recorded without a time: the event was already final or ready when it was first read
(a backfill, a catch-up after downtime, a repair), or the service was away while it happened. A missing time means
"at some earlier moment the service did not see", and such an event contributes no sample to finality latency.

A recorded time is an upper bound on the true one. It lags by at most the poll interval of the chain plus whatever
delay the provider has in advancing its own `finalized` and `safe` tags.

Recorded facts are never derived again (the obligation on `core.LogSink`): a row that is final stays final with its
time, whatever later positions say, including the first position after an operator rewound the chain. They are cleared
only when the row stops being canonical. A row that becomes canonical again starts without them, as a new row would.

`source_finalized` is an **inferred** state: no CCIP contract announces it. Rule `source-ready/v1`, with these inputs,
is what the API reports for it: the send's block, the requested finality, the recorded block that satisfied it, the
finality policy of the chain, and the time above.

### 22.4 Project

`Project` is called once per transaction (7.3) and does the following, in this order.

1. **Revert.** For the blocks in `Change.Reverted`: event rows of those block hashes that are canonical are marked
   `canonical = FALSE` with `orphaned_at = Change.At`, and their `final` and `ready` facts are cleared. Quarantine rows
   of those blocks (20.7) are deleted.
2. **Apply.** Each log of the batch is decoded by its first topic (20.1). A log that does not decode is quarantined
   (20.7) and the rest of the batch goes on. Each decoded event is inserted; a row that exists and is canonical is left
   exactly as it is; a row that exists and is not canonical becomes canonical again and starts afresh. A new or
   restored row that is final or ready by the positions known to this transaction (the batch's finalized height, and
   the position in `Change.Advance` when there is one) is recorded as such without a time: the service never saw it in
   any other condition.
3. **Advance.** With the position in `Change.Advance`: canonical rows of the chain that were stored by an earlier
   transaction, are not yet final and whose block is at or below the finalized block become final; canonical sends
   stored earlier that are not yet ready and satisfy 22.3 become ready. Whether a time is recorded follows 22.3.
4. **Lanes.** Insert a row into `lanes` for every pair of source and destination selector among the touched event
   rows that has none, in ascending order of `(source_selector, dest_selector)`. Then lock, in the same order
   (`FOR UPDATE`), the rows of the lanes for which this transaction touched a 1.6 send, a 1.6 execution or a commit
   root. 22.5 says why 1.6 needs it and 2.0 does not.
5. **Collect** the message ids touched by steps 1 to 3: those of the sends and executions that were inserted,
   restored, reverted or given a fact, and those of the messages already known that a touched commit root covers.
6. **Lock.** In ascending order of message id, insert a placeholder summary for every collected id that has none
   (`INSERT ... SELECT ... ORDER BY message_id ON CONFLICT DO NOTHING`), then lock the summaries of all collected ids,
   again in ascending order (`SELECT ... ORDER BY message_id FOR UPDATE`). A placeholder has no state. It is always
   overwritten or deleted in step 7, and a deferred constraint refuses to commit a summary without a state.
7. **Fold.** Read every event row of the locked messages and the canonical roots covering them, compute `Fold` for
   each, and write the summaries that differ from what is stored. A summary that did not change is not written, so
   `updated_at` moves only when something about the message did.
8. **Announce.** One notification per lane with a changed summary (28.6). It is delivered if and when the transaction
   commits.

Locks are taken in one order everywhere: the lease row, the cursor, the chain's own rows (event rows in
`(block_number, log_index)` order where a statement changes more than one), lanes in `(source_selector,
dest_selector)` order, then summaries in message-id order. Lanes and summaries are the only rows that transactions of
two chains both lock, and each transaction takes all of them in one sorted pass, which is why the sink is called once
per transaction and not once per step. Two transactions can therefore wait for one another but not in a cycle. Row
locks are used, not advisory locks: a batch can touch thousands of messages, and advisory locks would have to fit the
server's shared lock table. The database's deadlock detector remains as a backstop; its error is transient
(`store.Classify`) and the transaction is retried.

### 22.5 Why the summary does not depend on the order of arrival

Events of one message arrive from two chains through two independent engines, possibly in two processes. The execution
can be stored before the send (the source chain is behind), the commit root before either, and every event can arrive
more than once.

The lock in step 6 is what makes the fold safe under `READ COMMITTED`. Suppose the source engine stores the send of a
message while the destination engine stores its execution. Each inserts its own event row first; neither can see the
other's uncommitted row. Without the lock each would compute a summary from half of the events, and the later commit
would overwrite the earlier one with a summary that lacks its event. With the lock, the second transaction waits in
step 6 until the first has committed; its read in step 7 is a new statement and sees the first one's event row; its
fold covers both. Whichever transaction commits last has seen everything committed before it, so after any set of
transactions has committed the summary equals `Fold` of all their event rows.

Commit roots (1.6) do not name messages: a root covers a range of sequence numbers of one source chain. A canonical
root covers a 1.6 message when the two agree on the destination selector and the source selector, the message's
sequence number lies in `min_seq_nr..max_seq_nr`, and the contracts agree: when the send was observed, the root names
its OnRamp (the 20-byte address, after removing the left padding of a 32-byte value); when the message has canonical
executions, the root was accepted by the OffRamp that emitted them. The match is made from both directions, so that
the order does not matter: when a root is stored, the summaries of the messages it covers are folded again; when a send
or an execution is stored, the fold looks up the roots that cover it.

The summary lock does not protect this match, because a root and a message that is just being created share no row.
The transaction that stores the root cannot see the uncommitted summary, so it does not lock it; the transaction that
creates the summary cannot see the uncommitted root. Both would commit, and the summary would lack its commit until
something else touched the message. The lane lock of step 4 closes that window: both transactions lock the lane's row
before they look for each other's rows, so the second one looks after the first has committed. 2.0 has no such
association (every row of a 2.0 message carries its id), and its transactions do not lock lanes; they only make sure
the row exists, which the API uses to list lanes.

A sequence number that a root covers and for which no send or execution has been seen has no summary. Such gaps are
what the detector of 25.4 looks for.

### 22.6 Retention

Event rows that are not canonical are deleted `maintenance.OrphanedLogRetention` after they were orphaned, like the raw
logs they came from (9.4). `lifecycle.PruneOrphaned(ctx, tx, cutoff, limit)` selects at most `limit` such rows in
`(chain_id, block_number, log_index)` order with `FOR UPDATE SKIP LOCKED`, deletes them, and runs steps 6 and 7 for
their messages, so a summary whose last row disappears is deleted with it and one that keeps canonical rows loses its
`reorged` mark. Deleting rows that are not canonical cannot change which root covers which message, so it needs no
lane lock. Quarantined logs (20.7) go when their raw log goes.

## 23. The message state machine

A message's state is not a record of transitions. It is computed by `Fold` (22.2) from the evidence that is canonical
at the moment, so it can move backwards when a reorganisation takes evidence away, and it never depends on the order in
which the evidence arrived.

### 23.1 States

| State | Means | Evidence | Provenance | Versions |
|---|---|---|---|---|
| `sent` | The source OnRamp accepted the message. | A canonical `CCIPMessageSent`. | observed | 1.6, 2.0 |
| `source_finalized` | The source-side condition the message asked for has been reached: CCIP's off-chain components may act on it. | The send is ready (22.3). | inferred, rule `source-ready/v1` | 1.6, 2.0 |
| `committed` | The destination OffRamp accepted a commit report whose range covers the message's sequence number. | A canonical commit root covering the message (22.5). | observed | 1.6 |
| `failed` | Execution was attempted on the destination and failed, and no successful execution has been seen. | A canonical `ExecutionStateChanged` with state 3 (failure), and none with state 2. | observed | 1.6, 2.0 |
| `executed` | Execution succeeded on the destination. | A canonical `ExecutionStateChanged` with state 2 (success). | observed | 1.6, 2.0 |
| `orphaned` | Every event of the message was seen only on blocks that are no longer canonical. | Event rows, none of them canonical. | observed | 1.6, 2.0 |

The state is the highest that has evidence, in this order: `executed`, `failed`, `committed`, `source_finalized`,
`sent`. `orphaned` applies only when no row is canonical.

Three things about the table are deliberate.

- **`committed` claims exactly what was seen.** The report proves that a root over the range was accepted. That the
  message is a leaf of that root follows from how CCIP builds reports, and the service does not verify it: it has no
  Merkle proof before execution.
- **There is no `verified` state.** In 2.0 verification happens off-chain and leaves nothing on either chain before
  execution (section 19). Between `source_finalized` and `executed` the service knows only that no execution has been
  seen.
- **Lateness is not a state.** Whether a message is late is a judgement against thresholds an operator chose; it is
  reported as flags (25.1), beside the state, never instead of it.

`source_finalized` is the one inferred state. Wherever the API reports it, it reports the rule and its inputs: the
send's block, the finality the message asked for, the recorded block that satisfied the condition, the chain's finality
policy with its source (section 24), and when the service recorded it, or that it did not see it happen.

### 23.2 Transitions

| From | To | When |
|---|---|---|
| none | `sent` | A send is stored. |
| none | `executed`, `failed` | An execution is stored for a message whose send was never seen: the source chain is not indexed, or the send lies before the first indexed block. |
| `sent` | `source_finalized` | The send becomes ready (22.3). |
| `sent`, `source_finalized` | `committed` | A root covering the message is stored (1.6). |
| `sent`, `source_finalized`, `committed` | `failed` | A failed attempt is stored. |
| any but `executed` | `executed` | A successful execution is stored. From `failed` this is a retry: by the DON or by hand in 1.6, by anyone in 2.0. |
| any | a lower state | The block of the evidence that decided the state stops being canonical. The state is whatever the remaining evidence supports. |
| any | `orphaned` | The last canonical row of the message stops being canonical. |
| `orphaned` | any | An event of the message is seen on the canonical chain again. |

States are skipped whenever evidence arrives in another order than the protocol produced it, and that is normal: a
message goes from `sent` straight to `executed` when the destination chain is read ahead of the source chain's
finality, or when the service's view of source finality lags behind CCIP's own. An execution that is stored before the
send is ready is counted (`sentinel_messages_executed_before_ready_total`): a steady stream of them on one chain says
that the finality policy configured for it is more cautious than the one CCIP applies.

### 23.3 What a message looks like from one side

| Indexed | 2.0 | 1.6 |
|---|---|---|
| Source and destination | `sent`, `source_finalized`, `failed`, `executed` | `sent`, `source_finalized`, `committed`, `failed`, `executed` |
| Source only | `sent`, `source_finalized`; never assessed for lateness (25.1) | the same |
| Destination only | `failed`, `executed`; no sender, receiver or payload | `failed`, `executed`, with the commit that covered it when one was seen. A committed message that is never attempted has no summary; 25.4 finds it. |

### 23.4 The timeline

For one message the API returns a timeline (28.3). It is built from the event rows, not from the summary, so it shows
everything that was seen, including what a reorganisation removed:

- the send, with its block, transaction and log;
- source finality: reached (with the rule, its inputs and the time, or the statement that the time was not observed),
  or pending;
- for 1.6, the commit;
- for 2.0, one entry `verification` with status `not_observable`, so that the gap is visible and explained;
- every execution attempt in order, failed ones included, with the return data and, when known, the details of 27;
- rows that are no longer canonical, marked as such.

Every entry carries its provenance, the reference to its evidence (chain, block number and hash, transaction, log
index), and whether its block is final.

### 23.5 Properties

These hold for every sequence of ingestion transactions, and the tests of `internal/lifecycle` generate sequences to
check them:

1. The summary of a message equals `Fold` of its event rows. In particular it does not depend on the order in which
   the rows were stored, on how they were split into transactions, or on how often a log was delivered.
2. A message with a canonical successful execution is `executed`, whatever else is stored.
3. Reverting blocks and applying the same blocks again gives the summary it had before, except for the times of
   finality and readiness, which are recorded afresh.
4. No committed summary lacks a state, and no summary exists for a message without event rows.

## 24. Finality per chain

Section 6.1 defines the two policies. This section says which one each chain gets, and why.

The policy answers one question: from which moment may CCIP's off-chain components treat a source block as final? The
best public evidence is how Chainlink's own node software is configured for each chain, because CCIP 1.6 reads source
chains through it (`docs/research/chainlink-node.md` section 3), and what the CCIP documentation says about each chain
(`docs/research/official-docs.md` section 5). Both agree for every chain below.

| Chain | Chain id | Selector | Policy | Safe tag | Evidence |
|---|---|---|---|---|---|
| Ethereum | 1 | 5009297550715157269 | `tag` | yes | node: `FinalityTagEnabled = true`; docs: "Finality tag" |
| Arbitrum One | 42161 | 4949039107694359620 | `tag` | yes | the same |
| Base | 8453 | 15971525489660198786 | `tag` | yes | the same |
| OP Mainnet | 10 | 3734403246176062136 | `tag` | yes | the same |
| Polygon PoS | 137 | 4051577828743386545 | `depth`, 500 blocks | no | node: `FinalityTagEnabled = false`, `FinalityDepth = 500`, with the comment that the tag has been violated on this chain; docs: "Block depth (500 blocks)" |
| Avalanche C-Chain | 43114 | 6433500567565415381 | `tag`, offset 2 | no | node: tag enabled, `FinalizedBlockOffset = 2`; docs: "Finality tag" |
| BNB Smart Chain | 56 | 11344663589394136015 | `tag`, offset 2 | no | the same |
| Ethereum Sepolia | 11155111 | 16015286601757825753 | `tag` | yes | node defaults for the testnet |
| Arbitrum Sepolia | 421614 | 3478487238524512106 | `tag` | yes | the same |
| Base Sepolia | 84532 | 10344971235874465080 | `tag` | yes | the same |
| OP Sepolia | 11155420 | 5224473277236331295 | `tag` | yes | the same |
| Avalanche Fuji | 43113 | 14767482510784806043 | `tag`, offset 2 | no | the same |
| Local development chain | configured | configured | `tag` | yes | the development node derives both tags from the head |

The safe tag is read only where it lies between the head and the final block and means something of its own: on
Ethereum and on the three rollups. Elsewhere finality takes seconds, or the public endpoints do not serve the tag
(Polygon), and a message that asks for `safe` is treated by the rule for finality (22.3). No message asks for it today:
the documentation calls the flag reserved for future use.

Polygon is the case that shows why the policy is configured and not read from the chain. Its nodes serve a `finalized`
tag, one public endpoint reported it one block behind the head, and CCIP does not trust it. The service follows CCIP,
not the node.

**What is not known.** In CCIP 2.0 the source chain is read by the verifiers of each message, which are separate
software, and their per-chain settings are not in the public sources that were examined. The service assumes they
wait as the node does. The counter of 23.2 is the check on that assumption.

**Timing defaults.** These are operator settings with defaults per chain, not protocol constants. `ExpectedFinality`
is the larger of the time the CCIP documentation gives and the gap between head and final block measured through
public endpoints on 2026-12-11, rounded up (`docs/research/official-docs.md` sections 5 and 7).

| Chain | Block interval seen | `PollInterval` | `LiveLagBlocks` | `HeadStallAfter` | `ExpectedFinality` |
|---|---|---|---|---|---|
| Ethereum | 12 s | 6s | 5 | 3m | 16m |
| Arbitrum One | 0.25 s | 2s | 240 | 5m | 19m |
| Base | 0.2 s | 2s | 300 | 2m | 18m |
| OP Mainnet | 2 s | 2s | 30 | 2m | 20m |
| Polygon PoS | 1.5 s | 3s | 40 | 2m | 17m |
| Avalanche C-Chain | 1 s | 2s | 60 | 2m | 10s |
| BNB Smart Chain | 0.45 s | 2s | 130 | 2m | 10s |
| Ethereum Sepolia | 12 s | 6s | 5 | 3m | 18m |
| Arbitrum Sepolia | 0.3 s | 2s | 240 | off | 17m |
| Base Sepolia | 0.2 s | 2s | 300 | 2m | 24m |
| OP Sepolia | 2 s | 2s | 30 | 2m | 26m |
| Avalanche Fuji | 1 s | 2s | 60 | 2m | 10s |

`LiveLagBlocks` is about one minute of blocks. `HeadStallAfter` is off for Arbitrum Sepolia because that chain produces
a block only when there is a transaction, as the node's own configuration notes. `FinalityStallAfter` (25.3) defaults
to three times `ExpectedFinality` and at least ten minutes.

These rows are built in as **presets** (section 29), keyed by name, together with each chain's Router address from the
CCIP directory. A preset is a starting point: every field can be overridden, and a chain that has no preset is
configured in full.

## 25. Detection

Section 22 records facts. This section draws conclusions from them: that a message is late, that a lane is failing,
that a chain has stopped finalising. Every conclusion here is **inferred**, carries the rule that produced it and the
facts it used, and can be reproduced from the stored rows.

### 25.1 What "late" means

A message cannot be late before CCIP may act on it, so the clock starts when the message is ready (22.3):

- `base` is `source_ready_at` when the service recorded that time. When the message is ready but the service did not
  see it become so, `base` is an estimate and is labelled as one: `sent_at + ExpectedFinality` of the source chain
  (section 24), or `sent_at` itself for a message that asked for a block depth;
- `execution due = base + DelayedAfter`, `stalled at = base + StalledAfter`. Both periods are set per lane in the
  configuration, with defaults of 15 minutes and 2 hours. They are operator thresholds, not protocol constants: CCIP
  promises no execution time.

Lateness is a statement about the destination chain, so it is judged by the destination chain's clock, and only when
the service can actually see that chain. A message is assessed only if all of these hold:

1. its send was observed, it is ready, and it has no successful execution;
2. its destination chain is indexed, and that chain's status is `live`;
3. it was sent at or after the destination chain's **coverage time**, because the execution of an older message may
   lie where the service has not looked. The coverage time is the block time of the first block of the chain's live
   stream (`ingest_cursors.from_block_time`). A backfill stream that reaches into the live stream's range (its last
   block is at or above the live stream's first: the backlog of a late start, the history of a contract the filter
   gained, 7.1 and 7.5) may hold the execution of any message sent before the stream existed. While such a stream is
   unfinished the chain is **catching up**, and its coverage time is the time at which the newest of them was created.
   History below the live stream's first block cannot hold the execution of a message sent after that block, so asking
   for it changes nothing. `core.CoverageTime` computes both.

Then, with `seen until` being the block time of the destination chain's recorded head:

| Flag | Condition |
|---|---|
| `delayed` | `seen until >= execution due` |
| `stalled` | `seen until >= stalled at` |
| `manual_execution_eligible` | 2.0: the state is `failed` (anyone may execute a 2.0 message again). 1.6: the state is `failed`; or the state is `committed` and the block time of the destination's recorded head exceeds the block time of the commit by more than the OffRamp's `permissionLessExecutionThresholdSeconds` as last read by the registry (21.3). With the threshold unknown the flag is not set. |
| `reorged` | the summary's `reorged` mark (22.2); not an assessment, and set regardless of conditions 1 to 3 |

`manual_execution_eligible` is a statement about the contract's rules, not about lateness, and does not depend on
conditions 2 and 3.

A message that fails one of the conditions gets no lateness flag, and the API says why. The reason is the first of
these that applies: `executed`, `orphaned`, `send_not_observed`, `not_ready`, `destination_not_indexed`,
`destination_not_live`, `before_coverage`; when none does it is `assessed`. "Not flagged" must never be read as "on
time" when the truth is "cannot tell".

The rule is one pure function, `core.AssessMessage`, used by the alert evaluator and by the API alike, so a message
cannot be late in one place and on time in the other. Its rule id is `execution-delay/v1`.

### 25.2 The evaluator

The `alerts` role runs one evaluator, a singleton under the lease `alerts/evaluator` (9.1). Every
`alert.EvaluateInterval` it evaluates each enabled rule. A rule reads the database and returns, per **key**, one of:

- a **finding**: severity, title, summary, evidence;
- **clear**: the condition does not hold;
- **unknown**: the rule cannot tell for this key right now. The three rules about messages (`messages_delayed`,
  `executions_failed`, `commit_unexecuted`) are unknown, not clear, for a key without a finding whose destination chain
  is not `live` or is catching up (25.1): what they did not find may be where the service has not looked.

For each rule, in one transaction that begins with `CheckFence`: a finding opens or refreshes the incident of that
rule's kind and key (`IncidentStore.Open`); a clear key resolves it; an unknown key leaves it as it is. An incident is
never resolved because the service lost sight of the thing it describes. A rule that fails is retried at the next
interval and is counted (section 30); it does not affect the other rules.

The evaluator owns the incident kinds of its rules and never touches the kinds the indexer opens itself
(`all_providers_down`, `chain_halted`, `reorg_beyond_finality`, `reconciliation_mismatch`, `unsupported_contract`,
`decode_failures`). `core.IncidentKind` lists all of them; no other kind exists.

### 25.3 Rules

| Kind | Key | Finding when | Severity |
|---|---|---|---|
| `messages_delayed` | lane | at least one message of the lane is `delayed` | `warning`; `critical` once one is `stalled` |
| `executions_failed` | lane | at least one message of the lane is in state `failed` and its last attempt is younger than `FailedLookback` | `warning` |
| `commit_unexecuted` | destination chain and source selector | 25.4 | `warning` |
| `finality_stalled` | chain | the chain's policy is `tag` and the block time of the recorded head exceeds that of the recorded finalized block by more than the chain's `FinalityStallAfter` | `critical` |
| `head_stalled` | chain | the chain's `HeadStallAfter` is not zero, a head is recorded, and the service's clock is ahead of the block time of the recorded head by more than `HeadStallAfter` | `warning` |
| `lane_cursed` | lane; `chain:<selector>` for a global curse | the registry's last status check found the curse on either side (21.3) | `critical` |
| `lane_disabled` | lane | the registry's last status check found the lane disabled on either side (21.3) | `info` |

The evidence of a lane finding is the number of affected messages, the oldest of them, and up to
`alert.EvidenceLimit` message ids, oldest first. Individual messages do not get incidents: an outage that delays ten
thousand messages is one incident per lane, not ten thousand alerts.

`finality_stalled` compares two block times of the same chain, so it needs no clock of the service and no assumption
about the chain's block interval. `FinalityStallAfter` defaults to three times the chain's `ExpectedFinality`, and not
less than ten minutes. Under a `depth` policy the final block moves with the head by construction, so the rule does not
apply. `head_stalled` is the one rule that compares a chain's clock with the service's own; it is `unknown`, not clear,
while the chain's status is `degraded` or `halted`, because then it is the service that is not looking.

The two lane-status rules are `unknown` for a side whose status the registry could not read. Chain health otherwise
(providers, lag, reorganisations) is reported through metrics and the chain's status, not through incidents: an
incident is for something a person should look at.

The message rules read the lane's messages that are not yet executed, oldest first, at most `alert.ScanLimit` of them,
and apply `core.AssessMessage` to each. When the limit is reached the evidence says that the count is a lower bound.

Each rule can be disabled and its thresholds changed in the configuration (section 29). `GET /api/v1/alerts/rules`
lists the rules as configured; the configuration file is the only way to change them.

### 25.4 Committed and never executed (1.6)

On a 1.6 lane whose source is not indexed, the service sees commit reports and executions but no sends. A commit root
covers sequence numbers `min..max` of one source chain; each of them must eventually be executed, in an execution
event that names its sequence number. A sequence number that stays without any execution attempt is a message that is
stuck after commit, found without ever having seen it sent.

For each canonical root on an indexed chain whose status is `live`, emitted at or after that chain's coverage time
(25.1), not older than `CommitLookback` and older than `CommitExecutionBudget` by the chain's own clock: count the sequence
numbers in `min..max` that have no canonical execution row, successful or not, from the same OffRamp for that source
selector. A count above zero is a finding. The evidence names the roots and the first missing sequence numbers.

A sequence number that has only failed attempts is not missing; its message has a summary in state `failed` and is the
business of `executions_failed`.

## 26. Alert delivery

An alert is the announcement of an incident transition: opened, escalated, resolved. Incidents announce themselves on
the outbox (9.3), in the transaction of the transition, so there is exactly one message per transition, whichever part
of the service caused it.

Delivery has two stages, both outbox consumers in the `alerts` role, and neither needs a lease (9.2).

1. **Routing.** A worker claims messages of topic `incident`, reads the incident, and for every configured channel
   whose filter accepts it (minimum severity, kinds, data source) enqueues one message of topic `alert/<channel>`
   with the key of the incident message it is routing, in the transaction that acknowledges that message. Enqueue is
   idempotent on the key, so routing the same transition twice creates nothing new.
2. **Sending.** A worker per channel claims its topic and delivers. The incident is read at delivery time, so a retry
   sends the current state; the transition and its time come from the message.

Channels:

| Type | Delivery |
|---|---|
| `log` | One structured log line at a level that follows the severity. |
| `webhook` | `POST` of a JSON document (`AlertNotification` in `api/openapi.yaml`) to a configured URL, with `Idempotency-Key: <topic>/<key>`. When a signing secret is configured, `X-Sentinel-Signature: sha256=<hex>` carries the HMAC-SHA256 of the body. |

A webhook delivery succeeds on any 2xx status. 408, 429 and 5xx, timeouts and connection errors are retried with
full-jitter backoff, honouring `Retry-After`; any other status is permanent and the message is buried at once with
the status as its error. After `coord.OutboxMaxAttempts` a message is buried. Redirects are not followed. The URL and
the secret come from environment variables named in the configuration; they are secrets like provider URLs and never
appear in a log, an error, a metric or the API.

Delivery is at least once (9.2). Receivers de-duplicate on the idempotency key.

Simulated data alerts like live data, and every notification says which it is (`dataSource`). A channel can refuse
one or the other.

## 27. Execution details

An execution event says that a message was executed, not how. The transaction that carried it says more, and it is
public. For each canonical execution row the indexer fetches the transaction once (`TransactionByHash`) and records:

- the sender and the recipient of the transaction, and its function selector;
- 1.6: whether the execution was manual (`manuallyExecute`) or came from the DON (`execute`), by selector;
- 2.0, when the transaction called the OffRamp's `execute` directly: the verifier addresses passed in the call, which
  are the only public record of who attested to the message, and whether a gas-limit override was supplied. When the
  call went through another contract the calldata is not the OffRamp's and these stay unknown.

This runs outside the ingestion transaction, as a worker per chain under the chain's lease, because it needs a network
call per execution and must not slow ingestion down. It is idempotent: the result is a function of the transaction,
and a row is updated only while the fetched transaction is in the block the row names. A transaction the provider does
not have yet is retried later, at most `lifecycle.EnrichAttempts` times. The fields are optional everywhere they
appear, a message is complete without them, and `Fold` never reads them.

## 28. The HTTP API

`api/openapi.yaml` is the contract for paths, parameters and schemas. This section fixes what the document cannot
express: what the values mean, where they come from, and how the server behaves.

### 28.1 Conventions

- The API is read-only: every operation is a `GET`. It has no authentication, because everything it serves is derived
  from public chain data; an operator who does not want it public puts it behind a proxy (`docs/threat-model.md`).
- Errors are `application/problem+json`. Unknown query parameters and malformed values are `400`, not ignored.
- Chain selectors and token amounts are decimal strings. Hashes and addresses are lowercase `0x` hex. A receiver or
  token address of another chain family is hex of whatever length that family uses. Times are RFC 3339 in UTC.
- Lists are paged by an opaque cursor that encodes the sort key of the last row and a digest of the filters; a cursor
  used with other filters is `400`. `limit` defaults to 50 and may not exceed 200. A page can be shorter than `limit`
  and still have a `nextCursor`; a list has ended when `nextCursor` is `null`.
- Every object derived from chain data carries `dataSource` (section 31). Every field that can be inferred carries its
  provenance, and an inferred value comes with the rule that produced it and that rule's inputs.
- Each request runs under `api.QueryTimeout`. Responses carry `Cache-Control: no-store` and `X-Request-Id`.

`internal/api` reads every table and writes none. It holds its own read-only queries; ownership of a table (section
3) is about who writes it.

### 28.2 Messages: the list

`GET /api/v1/messages` lists message summaries (22.2).

| Parameter | Meaning |
|---|---|
| `sourceSelector`, `destSelector` | The lane, or one side of it. |
| `state` (repeatable) | Messages in any of these states. Without it, every state except `orphaned`. |
| `flag` (repeatable) | Messages that have all of these flags (25.1). |
| `version` | `1.6` or `2.0`. |
| `sender`, `receiver` | Exact match on the stored bytes. A 20-byte `receiver` also matches the same address left-padded to 32 bytes, which is how a 1.6 send names an EVM receiver. |
| `txHash` | The message was sent, committed or executed in this transaction. |
| `sentAfter`, `sentBefore` | Bounds on `orderingTime`. |
| `q` | 32 bytes of hex: a message id or a transaction hash. 20 bytes: a sender or receiver. Anything else is `400`. |
| `sort` | `sentAt_desc` (default), `sentAt_asc`: by `(orderingTime, messageId)`. `updatedAt_desc`: by `(updatedAt, messageId)`. |

`flags` and `assessment` are computed when the request is served, by `core.AssessMessage` with the lane's thresholds
and the destination chain's recorded head; they are not stored, because they change as time passes without any event.
A filter on `delayed`, `stalled` or `manual_execution_eligible` selects candidates in SQL (messages that are not yet
executed) and applies the function to each, reading further candidates until the page is full or `api.FlagScanLimit`
rows have been examined.

### 28.3 Messages: one message

`GET /api/v1/messages/{messageId}` returns the summary and:

- what the send carried: fee token and amount, token transfers (amount delivered, amount requested, source pool,
  token addresses), payload length, the finality the message asked for (mode, depth, raw bytes), the OnRamp;
- the **timeline** of 23.4;
- **events**: every event row of the message, canonical or not, with chain, block number and hash, transaction, log
  index, contract, event name, and the flags `canonical` and `final`;
- **expectations** (25.1): the base time and whether it is an estimate, when execution is due, when the message
  counts as stalled, the rule id, and the reason when the message is not assessed;
- **latency**, in seconds, each present only when both of its ends are known: source finality (`sourceReadyAt -
  sentAt`), commit (`committedAt - sentAt`), execution after readiness, and end to end (`executedAt - sentAt`);
- anomalies recorded by the fold (22.2).

Times that are block timestamps (`sentAt`, `committedAt`, `executedAt`) are observed. `sourceReadyAt` is a time on
the service's clock (22.3), and the latencies that use it are labelled inferred.

### 28.4 Lanes and statistics

`GET /api/v1/lanes` lists lanes (21.4): the two chains, whether each is indexed, the versions seen, the OnRamp and the
OffRamps with what they report as type and version, the status of each side as last read (enabled, cursed, the block
and time of the reading, or why it is unknown), and counts for a window: messages, not yet executed, failed, delayed,
and the median and 95th percentile of end-to-end latency.

`GET /api/v1/stats/overview` gives the totals a landing page needs: messages by state, messages not yet executed,
delayed and stalled (a lower bound when `api.FlagScanLimit` was reached, and marked as one), open incidents by
severity, chains by status.

`GET /api/v1/stats/latency` gives the distribution of one latency for a lane or for all lanes, over a window of at
most 30 days: the count, the 50th, 90th, 95th and 99th percentiles, and a histogram with fixed bucket bounds of 5, 10,
30, 60, 120, 300, 600, 900, 1,200, 1,800, 3,600, 7,200, 14,400, 43,200 and 86,400 seconds. The stages are
`end_to_end`, `source_finality`, `commit` and `execution_after_ready`, as in 28.3. A message contributes to the window
in which its later end falls. Percentiles are computed in the database from the stored times when the request is
served; nothing is pre-aggregated.

`GET /api/v1/alerts/rules` lists the rules of 25.3 as configured, with thresholds, and the names and types of the
delivery channels. It never shows a channel's URL.

### 28.5 Chains, providers, incidents

The operations for chains, providers, sync streams, reorganisations, reconciliation runs, incidents, liveness and
readiness serve the tables of part one as they are. Readiness is `200` when the database answers and its schema is the
version the binary expects. `IncidentKind` in the API is exactly `core.IncidentKind` (25.2, 25.3).

### 28.6 The event stream

`GET /api/v1/stream` is a Server-Sent Events stream of **hints**: it says that something changed and which object,
never what the new value is. A client fetches the object through the operations above. The stream therefore cannot
serve stale or partial data, and losing an event costs freshness, not correctness; the dashboard also refreshes on a
timer.

How a hint travels:

1. The transaction that changes a row calls `pg_notify` on the channel `sentinel_events` with a small JSON payload
   (`core.Hint`) that names a topic and the object. PostgreSQL delivers it when and only if the transaction commits,
   and delivers identical payloads of one transaction once. For `chain_state` (topic `chain`), `provider_status`
   (`provider`), `ingest_cursors` (`sync`), `reorgs` (`reorg`), `incidents` (`incident`) and the status columns of
   `lane_contracts` (`lane`) a trigger does this, so the packages that write those tables know nothing of the stream.
   For message summaries the projector does it (22.4 step 8): one notification per lane and transaction, with the
   number of summaries changed and at most 20 of their ids.

   | Topic | Payload |
   |---|---|
   | `chain`, `provider`, `sync` | `{"topic": "chain", "chainId": 1}` |
   | `reorg` | `{"topic": "reorg", "id": 17, "chainId": 1}` |
   | `incident` | `{"topic": "incident", "id": 5}` |
   | `lane` | `{"topic": "lane", "chainId": 1, "role": "onramp", "remote": "<selector>"}` |
   | `messages` | `{"topic": "messages", "source": "<selector>", "dest": "<selector>", "count": 3, "ids": ["0x..."]}` |

2. Each API process holds one connection that listens on the channel. It merges hints for the same topic and key that
   arrive within `api.StreamCoalesce`, and sends each client the events it subscribed to (`topics`).

| Event | Sent when | Data |
|---|---|---|
| `chain.updated` | a chain's position or status changed | chain selector |
| `provider.updated` | provider statuses of a chain were written | chain selector |
| `sync.updated` | a cursor of a chain moved | chain selector |
| `reorg.detected` | a reorganisation was recorded | reorg id, chain selector |
| `incident.updated` | an incident opened, changed or resolved | incident id |
| `lane.updated` | the status of a lane's contracts was read and differs | lane id |
| `message.updated` | a summary changed | message id, lane id |
| `messages.changed` | more summaries of a lane changed than one hint lists | lane id, count |
| `resync` | hints may have been lost | none; the client refetches what it shows |

`resync` is the first event of every stream, and is sent again when the listening connection was re-established and
when a client's buffer (256 events) overflowed, in which case the buffer is dropped. There is no replay and
`Last-Event-ID` is ignored. A comment line is sent every 15 seconds as a heartbeat. At most `api.StreamMaxClients`
streams are open per process; beyond that the answer is `503` with `Retry-After`.

Notifications cost one thing worth knowing: PostgreSQL serialises the commits of transactions that notify, and most
ingestion transactions do, because a moved cursor or a new head sends a hint. The service commits a few transactions
per chain per second, so the cost is expected to be small; it has not been measured in isolation. The benchmark
(section 33) runs with the triggers in place, so its figures include it. ADR 0019 records this as a limit.

## 29. The configuration file

One YAML file configures every role. `sentinel run --config <file>` reads it; `sentinel config check --config <file>`
validates it and prints the effective configuration with every secret replaced by `<set>` or `<unset>`.

```yaml
database:
  urlEnv: SENTINEL_DATABASE_URL       # or url:
  maxConns: 20
http:
  listen: 127.0.0.1:8080
  staticDir: ""                       # serve the dashboard from this directory; empty: API only
  corsOrigins: []
log: { level: info, format: json }

chains:
  - preset: ethereum-mainnet          # section 24: ids, finality, timing, router
    start: finalized                  # or { block: N }, or { headMinus: N }
    remoteSelectors: []               # lanes to watch whose other chain is not configured here
    providers:
      - name: publicnode
        url: https://ethereum-rpc.publicnode.com
      - name: private
        urlEnv: ETHEREUM_RPC_URL      # read from the environment; never written to a file
        optional: true                # skipped when the variable is not set
        ratePerSecond: 25
        maxRange: 10000
  - name: local-a                     # a chain without a preset is configured in full
    chainId: 31337
    selector: "3379446385462418246"
    displayName: Local A
    networkType: local
    dataSource: simulated
    finality: { mode: tag, tagOffset: 0, safeTag: true }
    router: "0x5FbDB2315678afecb367f032d93F642f64180aa3"
    pollInterval: 500ms
    liveLagBlocks: 20
    headStallAfter: 0s
    expectedFinality: 10s
    providers: [ { name: anvil, url: http://127.0.0.1:8545 } ]

lanes:
  defaults: { delayedAfter: 15m, stalledAfter: 2h }
  overrides:
    - { source: ethereum-mainnet, dest: arbitrum-mainnet, delayedAfter: 25m }

alerts:
  evaluateInterval: 30s
  rules:
    executions_failed: { lookback: 24h }
    commit_unexecuted: { budget: 1h, lookback: 168h }
    lane_disabled: { enabled: false }
  channels:
    - { name: log, type: log, minSeverity: info }
    - name: ops
      type: webhook
      urlEnv: SENTINEL_WEBHOOK_URL
      secretEnv: SENTINEL_WEBHOOK_SECRET
      minSeverity: warning
      dataSources: [live]
```

Further top-level keys, `rpc`, `ingest`, `coord`, `registry`, `lifecycle`, `alert`, `api` and `maintenance`, override
the defaults of section 17 by parameter name in lower camel case (`rpc: { maxAttempts: 6 }`); the per-provider and
per-chain fields shown above override them for one provider or chain.

Rules:

- Unknown keys are errors, at every level. So is a duplicate chain name, chain id or selector. Validation reports
  every problem it finds, not the first.
- Durations are Go duration strings. Addresses are 20-byte hex. Selectors are decimal strings.
- **Secrets never appear in the file.** A database URL, a provider URL that carries a key, a webhook URL and a signing
  secret are named by environment variable (`...Env`). A literal `url` is for keyless public endpoints: one that
  contains user information or a query string is rejected. A provider whose key is part of the host name sets
  `hideHost: true` (5.2).
- `networkType: local` requires `dataSource: simulated`, and `mainnet` and `testnet` require `live` (section 31).
- A finality policy has a `depth` only under `mode: depth` and a `tagOffset` only under `mode: tag` (6.1).
- A chain needs at least one provider that is not optional, or one optional provider whose variable is set.
- `delayedAfter` must be shorter than `stalledAfter`. `coord.deliveryTimeout` may be at most half of
  `coord.outboxVisibility`. `lifecycle.maxObservationGap` must be at least three times the longest `pollInterval`.

`internal/config` owns the file format and the presets. It maps the file onto the configuration structs of the other
packages and is the only package that reads the environment. At start-up the indexer role writes the configured chains
to table `chains` (the file is the source of truth) and refuses to start when a stored chain's selector or finality
policy differs from the file, unless `--accept-chain-change` is given: a changed policy changes what "final" meant for
data that is already stored.

## 30. Protocol metrics

In addition to section 16. `source` and `dest` are chain names where the chain is configured and decimal selectors
otherwise; both are bounded by the lanes of the indexed chains.

| Metric | Type | Labels |
|---|---|---|
| `sentinel_ccip_events_total` | counter | `chain`, `event` (`send`, `commit_root`, `execution`), `version` |
| `sentinel_ccip_decode_failures_total` | counter | `chain`, `reason` (a fixed set of reason codes) |
| `sentinel_ccip_quarantined_logs` | gauge | `chain` |
| `sentinel_lifecycle_project_duration_seconds` | histogram | `chain`, `source` |
| `sentinel_lifecycle_summaries_written_total` | counter | `chain` |
| `sentinel_messages_pending` | gauge | `source`, `dest`, `state` (`sent`, `source_finalized`, `committed`, `failed`) |
| `sentinel_message_execution_latency_seconds` | histogram | `source`, `dest`, `version` |
| `sentinel_message_finality_latency_seconds` | histogram | `chain` |
| `sentinel_messages_executed_before_ready_total` | counter | `source`, `dest` |
| `sentinel_lifecycle_enrichment_total` | counter | `chain`, `outcome` |
| `sentinel_registry_discoveries_total` | counter | `chain`, `outcome` |
| `sentinel_registry_contracts` | gauge | `chain`, `role`, `supported` |
| `sentinel_registry_status_checks_total` | counter | `chain`, `outcome` |
| `sentinel_lane_side_status` | gauge (0 or 1) | `chain`, `role`, `remote`, `status` (`enabled`, `disabled`, `cursed`, `unknown`) |
| `sentinel_alert_evaluations_total` | counter | `rule`, `outcome` (`ok`, `error`) |
| `sentinel_alert_evaluation_duration_seconds` | histogram | `rule` |
| `sentinel_alert_deliveries_total` | counter | `channel`, `outcome` (`ok`, `retry`, `buried`) |
| `sentinel_alert_delivery_duration_seconds` | histogram | `channel` |
| `sentinel_http_requests_total` | counter | `route`, `status` |
| `sentinel_http_request_duration_seconds` | histogram | `route` |
| `sentinel_stream_clients` | gauge | |
| `sentinel_stream_events_total` | counter | `event` |
| `sentinel_stream_resyncs_total` | counter | `reason` (`connect`, `overflow`, `listener`) |

The two latency histograms count what the process saw happen: an execution stored by a live batch for a message whose
send is known, and a readiness whose time was recorded (22.3). They restart with the process and count a reorganised
execution again when it reappears; the API's statistics (28.4), computed from stored times, are the figures of record.
`sentinel_messages_pending` is read from the database on each scrape through an index that covers only messages that
are not yet executed. `route` is the path template of the OpenAPI document, never the path as requested.

## 31. Simulated and live data

Every chain is configured as `live` (a public network) or `simulated` (a local development chain, or synthetic data).
The label is stored with the chain and follows everything derived from it:

- a message, a lane, a reorganisation, a provider status and an incident carry the `dataSource` of their chain; a
  message or lane with one simulated side is simulated;
- `GET /api/v1/meta` reports `dataMode`: `live`, `simulated`, or `mixed` when the database holds both;
- alert notifications carry it, and a channel can be limited to one kind (section 26);
- the dashboard shows it on every page, not only where it is convenient: a banner while any simulated data is in
  view, and a mark on each simulated row.

The label comes from the configuration, not from guessing, and the configuration refuses the obvious mistakes
(section 29). The benchmark writes to a database of its own.

What simulated data proves is stated where it is produced (section 32): the pipeline, not the protocol.

## 32. Local chains, the simulator and live mode

### 32.1 Contracts

`contracts/` is a Foundry project with small contracts written for this project. They are **not** CCIP. Each emits
the events of section 20 with exactly the real signatures and encodings, and answers the view calls of section 21
with the real selectors and return layouts:

| Contract | Stands in for | Behaviour |
|---|---|---|
| `SimRouter` | Router | `typeAndVersion`, `getOnRamp`, `getOffRamps`, `ccipSend`; an owner sets and removes ramps. |
| `SimOnRamp20`, `SimOffRamp20` | 2.0 ramps | The OnRamp builds the packed message of 20.2 on chain, numbers it, and emits `CCIPMessageSent` with `messageId = keccak256(encodedMessage)`. The OffRamp's `execute` has the real selector, calls the receiver, keeps the per-message state and follows the rules of 20.4: one failure at most, a failed retry reverts, a second success reverts. |
| `SimOnRamp16`, `SimOffRamp16` | 1.6 ramps | 1.6 sends, commit reports with one or more roots, executions with the 1.6 event; the calls that stand for `execute` and `manuallyExecute` carry the real selectors. |
| `SimRMN` | RMN remote | `isCursed(bytes16)`, `isCursed()`, and an owner who curses and lifts. |
| `SimReceiver` | a receiving application | Succeeds, or reverts on request, so that failed executions and retries can be produced. |

The contracts are not copied from Chainlink's, which are published under a licence that does not permit that here
(`docs/research/chainlink-local.md` section 6); they share only event and function signatures. Chainlink Local was
considered and does not fit: its simulator runs both sides in one transaction on one chain and emits neither
`CCIPMessageSent` nor `ExecutionStateChanged` (same note, section 4).

So that nobody reads more into a green run than it shows:

| Proved by the local chains | Not proved by them |
|---|---|
| Ingestion over real JSON-RPC, from a real node, with real reorganisations and real finality tags | That real CCIP contracts emit what the simulator emits. The golden fixtures prove that for the decoders (20.8). |
| The whole path from a log to the API and the dashboard | Anything about CCIP's off-chain behaviour: who executes, when, and why not |
| The state machine and the detection rules under scripted timing, failure and retry | Latency figures: simulated latencies are whatever the script chose |

### 32.2 The simulator

`internal/sim` drives the contracts: deploy, send, commit, execute, fail, retry, curse, reorganise. It signs nothing
and holds no key. Transactions are sent from the development node's unlocked accounts, and the only nodes it will talk
to are ones that report a development chain id listed in its configuration. `cmd/simulator` wraps it as a traffic
generator for the demo stack: steady sends in both directions between two chains on 2.0 and on 1.6, executions after
the source block is final, and, at configurable rates, failed executions that are retried later, messages that are
never executed, reorganisations of the source chain above its final block, and a curse that is set and lifted.
Deployment is deterministic, so the Router addresses in `config/simulated.yaml` are constants.

`make up` starts the demo: PostgreSQL, two development chains, the simulator, `sentinel` with all roles, the
dashboard, Prometheus and Grafana. It needs no network access and no key. Everything it shows is labelled simulated.

### 32.3 End-to-end tests

`make e2e` runs scripted scenarios against two development chains and the real binary, and asserts through the HTTP
API only. Mining is under the test's control, so every scenario is deterministic. At least:

1. a 2.0 message: sent, source-finalized, executed, with the timeline and latencies it should have;
2. a failed execution and its successful retry;
3. a message that is never executed becomes delayed, then stalled, opens an incident, and the incident resolves when
   the message is executed;
4. a reorganisation of the source chain that removes a send (the message becomes `orphaned`) and one after which the
   send reappears in another block;
5. a reorganisation of the destination chain that removes an execution: the message goes back to `source_finalized`;
6. a 1.6 message through `committed`, and a committed range with a sequence number that is never executed;
7. a curse set and lifted; a lane disabled;
8. the service stopped and started in the middle of each of the above.

### 32.4 Reliability tests

`make integration` runs the failure scenarios as black-box tests of the real binary against the scripted chain
(`internal/testkit/rpcserver`), with fault proxies in front of the chain and of the database. `internal/ccip/synth`
produces the logs: synthetic events with valid encodings, used by these tests, by the benchmark and by nothing in
production. Each scenario ends with the same assertion, the one that matters: when the dust has settled, every
message's summary equals the fold of the events the scripted chain holds as canonical, no event is missing, and none
is counted twice.

| Scenario | Fault injected |
|---|---|
| Duplicate events | The same range served twice; a provider that repeats logs; overlapping backfill and live ranges. |
| Out-of-order events | Executions readable before sends; commit roots before either; chains started in either order. |
| Worker crash | The process is killed at random points while it ingests, several times. |
| RPC timeouts and rate limits | Stalled responses, HTTP 429 with and without `Retry-After`, range limits that change. |
| Chain unavailable | Every provider of one chain down for a while; the other chain keeps going. |
| Source reorganisation | Reorganisations of varying depth above the final block; one below it, which must halt the chain. |
| Database interruption | Connections cut mid-transaction; the database unreachable for a while. |
| Concurrent processing | Two processes on the same chains; a lease holder paused beyond its expiry and resumed. |
| Restart and recovery | Clean stops and restarts at every stage; cursors resume without gaps or repeats. |
| High volume | At least 100,000 events, with the faults above mixed in at a low rate. |

### 32.5 Live mode

`config/live.example.yaml` configures a small set of public networks with keyless public endpoints
(`docs/research/official-docs.md` section 7). `sentinel run` with it observes real lanes and changes nothing anywhere.
Because public endpoints limit history, the default start is the final block at first start; older history is an
explicit choice.

No test in `make verify`, `make integration` or `make e2e` touches the internet. `make live-check` is a separate,
opt-in command that runs discovery and a short read against the public endpoints and reports what it found; its
output is evidence that live mode works on the day it was run, and is recorded with its date.

## 33. The benchmark

`make bench` measures the real binary against the scripted chain and a PostgreSQL instance with durable settings (not
the test server, which has `fsync` off).

- **Workload.** Two chains and, by default, 100,000 messages: 200,000 events, a send and an execution each, generated
  by `internal/ccip/synth` from a fixed seed.
- **Backfill.** All events exist and are final when the service starts. Measured: time to ingest everything, logs and
  messages per second, peak memory and CPU time of the process, size of the database.
- **Live.** The chains then grow at a fixed rate of events per second. Measured: the distribution of the delay from
  the moment a block exists to the moment its messages are visible through the API.
- **Reads.** With the database populated and ingestion running: latency of the list, a filtered list, one message and
  the statistics under a fixed number of concurrent clients.

Raw results are written to `bench/results/<run>/` as JSON, with the machine, operating system, Go and PostgreSQL
versions, the commit and the configuration. `bench/report` renders `docs/benchmarks.md` from those files and from
nothing else: no figure in the documentation is typed by hand. The benchmark is run alone on an idle machine, and the
report says what it does not measure: the latency of real providers, which dominates in live operation.
