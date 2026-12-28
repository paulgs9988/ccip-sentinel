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
| `internal/store/` | Connection pool, transaction helper, PostgreSQL error classification. `internal/store/migrate` is the migration runner; it creates and owns the table `schema_migrations`. |
| `internal/rpc/` | JSON-RPC client and the provider pool (section 5). Implements `core.ChainClient`, `core.Pinner`, `core.ProviderReporter`. Owns table `provider_status`. |
| `internal/chain/` | Finality policy, chain observation, the stored block window (section 6). Implements `core.ChainView`, `core.BlockWindow`, `core.BlockWindowWriter`. Owns tables `chains`, `blocks`, `chain_state`. |
| `internal/ingest/` | The ingestion engine, the finality reconciler and the resume operation (sections 7 and 8). Owns tables `raw_logs`, `ingest_cursors`, `reorgs`, `reconciliation_runs`. |
| `internal/coord/` | Leases with fencing tokens and the transactional outbox (section 9). Implements `core.LeaseManager`, `core.Outbox`. Owns tables `leases`, `outbox`. |
| `internal/incident/` | Incident store. Implements `core.IncidentStore`. Owns table `incidents`. |
| `internal/maintenance/` | The retention job (9.4). Owns no table; calls the owning packages. |
| `internal/testkit/` | Test support: fake clock, scripted fake chain, per-test database. `internal/testkit/rpcserver` serves the fake chain over JSON-RPC; `internal/testkit/faultproxy` is a TCP proxy that can cut connections. Imported only by test files, by the suites under `test/` and by the benchmark (section 33); never by the binary. |
| `internal/ccip/` | Decoding of CCIP events and of the view calls the registry makes (section 20). Pure functions that import only `core`. `internal/ccip/synth` builds synthetic events for tests and the benchmark. |
| `internal/registry/` | Contract discovery and lane status (section 21). Owns tables `contracts`, `lane_contracts`. |
| `internal/lifecycle/` | The message projector: implements `core.LogSink` (section 22), the fold, execution details (section 27), retention of its own rows. Owns tables `message_sends`, `message_executions`, `commit_roots`, `messages`, `lanes`, `decode_failures`. |
| `internal/alert/` | The evaluator (section 25); `internal/alert/delivery` sends alerts to their channels (section 26). They own no table: they use incidents and the outbox through `core`. |
| `internal/api/` | The HTTP API and the event stream (section 28). Reads tables that other packages own, writes none. |
| `internal/config/` | The configuration file and the chain presets (section 29). The only package that reads the environment. |
| `internal/buildinfo/` | Version, commit and build date of the binary, set when it is built; the `sentinel_build_info` metric. |
| `internal/sim/` | Drives the simulator contracts (32.2). `internal/sim/artifacts` embeds their compiled form, and `internal/sim/artifacts/gen` writes it (`make sim-artifacts`). Imported only by `cmd/simulator` and by tests. |
| `contracts/` | Foundry project with the simulator contracts (32.1). |
| `bench/` | The benchmark and the generator of its report (section 33). |
| `test/` | Suites that run the built binary from outside: `test/integration` against the scripted chain (`make integration`; the reliability tests of 32.4), `test/e2e` on development chains (`make e2e`; 32.3). |
| `fixtures/golden/` | Logs returned by public nodes, with decodes made by an independent tool, that the decoders are tested against (section 20). |
| `tools/` | `tools/demo` runs the local demonstration without containers (`make demo`); `tools/fixtures` holds the scripts that build and verify the golden fixtures. |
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
`chain inspect`, `chain resume`, `decode retry` and `live-check`. `run` starts the roles named by `--roles` (default:
all): `indexer` (contract discovery, chain engines, reconcilers and the retention job), `alerts` (detectors and
delivery), `api`. `chain inspect` and `chain resume` are the operator commands for a chain that halted on a finality
violation (7.7); `decode retry` decodes quarantined logs again (20.7); `live-check` reads from the configured
endpoints without a database and reports what it found (32.5). Every process serves liveness, readiness and
`/metrics` on its HTTP listener; the `/api/v1` operations are served by the `api` role.

With `http.staticDir` set, the `api` role also serves the dashboard from that directory. The dashboard's addresses
are routes of a single-page application, so a request for a path that is not a file of the directory and does not
begin with `/api/` is answered with `index.html`, unless the last segment of the path has a file extension: a missing
asset is answered with status 404, because a page in place of a script hides a broken deployment. The probes,
`/metrics` and every path that begins with `/api/` are never answered from the directory. A directory is never
listed, a file whose name begins with a dot is not served, and neither is a file that a symbolic link places outside
the directory.

**Stopping.** SIGINT or SIGTERM ends `run`. One root context is cancelled; every role returns and is joined; the
leases are released, so that another process takes over at once; the event streams of connected clients (28.6) are
closed; the listener finishes the requests in flight; the pool closes; the process exits 0. A second signal, or
fifteen seconds without completion, ends the process at once with status 1.

**Restarts.** A chain's role, the alert evaluator or a delivery worker that ends with an error other than a lost
lease is started again by the binary after a pause that grows to a bound, and is counted in
`sentinel_role_restarts_total` (section 16). It does not stop another chain or another role. A changed log filter
(7.5) is not an error: the chain's run is joined and the next one starts under the same lease. The listener is the
exception: a process that cannot be probed ends with status 1. A panic is a defect and is not recovered: the
process exits with a non-zero status, its supervisor starts it again, and meanwhile its leases expire and are taken
over from the stored state (section 11). One case is handled differently. The handler of a single API request
only reads, inside a transaction that is rolled back, so a panic there is logged, answered with status 500, and ends
that request alone.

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
`Pinner.Distrust` opens the circuit directly, whether or not the client it names has been released. It is the one
way a provider is set aside for what it answered and not for failing to answer, so it leaves a trace of its own: the
counter `sentinel_rpc_provider_distrusted_total`, a log line at warning level with the chain, the provider's name and
the reason it was given, and `inconsistent` as the provider's last error in the status the API serves.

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
   match means "no reorganisation visible from here", and the observation is returned (the caller treats it as stale,
   7.2); a mismatch is handled as in step 7. When no stored block is at or below the head, step 3 has compared `R`.
   An observation from behind moves the finalized block only to where the stored blocks are known to follow: its
   finalized block is the upstream's when that lies at or below the stored block that matched, and `R`, with the
   recorded hash and time, in every other case. Above the block that was compared the upstream may be on another fork,
   and a finalized block taken from there would not be an ancestor of the stored blocks above it.
6. Otherwise compare the block at the tip's height with the tip. Equal hash: no reorganisation.
7. On a mismatch, walk the window downwards in batches (`BlockWindow.Descending`, `HeadersByNumbers`) to the first
   stored block whose hash still matches. That block is the `Ancestor`. The batches grow: 1, 4, 16, and from then on
   `chain.WalkBatchSize` stored blocks, and none is larger than `WalkBatchSize`. Most reorganisations are a block or
   two deep, and finding that out should not cost a rate-limited endpoint 64 headers. If no stored block matches, the ancestor is the recorded finalized block,
   provided its hash still matches; if it does not, `BeyondFinality`. `Orphaned` is every stored block above the
   ancestor.

A `Reorg` beyond finality has no ancestor. Its `Orphaned` is `R` followed by every stored block, and its `OldTip` is the
stored tip, or `R` when the window is empty.

When the comparison of step 5 or 6 matched, the stored blocks at and below the compared one are the blocks the
upstream serves by number, because each stored block names its parent. The same holds for the stored blocks at and
below the ancestor that step 7 found. If one of them is at the height of the
upstream's finalized block and has another hash, the upstream's two answers contradict each other: `KindInconsistent`,
and no observation is returned. Under a policy that subtracts an offset from the `finalized` tag (6.1), the block the
tag itself names is held to the same rule: it is an answer of the upstream too. The check comes after the match, or
after the ancestor is found, and not before. Before either, a reorganisation
that has since become final looks the same, and that is for steps 3 and 7 to find.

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
  in), and when the log filter gains addresses (7.5). The first of the three is an operation of the engine
  (`RequestHistory`) that no command of the binary calls yet: today the depth of history is the chain's configured
  start, chosen before the first run.

The backlog is split when a run of the engine finds more than `ingest.BackfillSegment` blocks between the live cursor
and the recorded finalized block, at a first start or after a long stop. The blocks from the cursor up to the
finalized block become backfill streams of at most `BackfillSegment` blocks each, created in the transaction that
moves the live cursor to the block after the finalized one. Workers take the streams of a chain newest first, so that
the most recent history is read first. A worker takes only a stream whose next block is at or below the recorded
finalized block, and gives the stream back when the rest of its range lies above that block: a stream that waits for
finality holds no worker.

A backfill stream's name says what it covers: its origin, its range and the fingerprint of the filter it reads with.
Creating a stream under a name that exists already sets that stream back: it becomes active, its next block is the
first of its range, and its `created_head_time` is that of the new creation. A range that a split or a filter change
names is therefore read, whatever was read under that name before, and reading it again changes nothing that is
stored (7.3). An operator's request for history names a range at or below the recorded finalized block; it is refused
where that range is already read, or being read, with the current filter: at or above the live stream's first block,
or inside a backfill stream that carries the current filter's fingerprint.

Backfill streams only ever read blocks at or below the recorded finalized block, so they never interact with
reorganisations. A backfill stream keeps the block time of the chain's recorded head at the moment it was created
(`created_head_time`): no block of its range is newer, which is what lets 25.1 say which messages the unread part of
the range can still concern. A rewind that makes a stream read blocks again (7.7) gives it the head time of that
moment: the blocks it reads then may be newer than those it read before.

### 7.2 The live cycle

The engine for a chain runs this loop while it holds the chain's lease.

1. `Pin` a provider. On `ErrNoProvider`, back off and try again; once this has lasted `DegradedAfter` the chain is
   `degraded` and an `all_providers_down` incident stays open until a pin succeeds.
2. `Observe`. On error, back off (capped exponential with jitter) and retry. If the observation is stale (head below the
   stored tip, no reorganisation), count it and wait for the next poll: nothing is written from a stale observation,
   and no position is recorded from it. After `StaleObservations` in a row release the pin so that the pool can choose
   again.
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
and 3, except that it observes again once the chain's `PollInterval` has passed since its last observation, compares
nothing with stored blocks in step 6, and appends nothing to the window.

### 7.3 The write transaction

One transaction per range, `READ COMMITTED`, in this order (the order is the lock order; keep it):

1. `LeaseManager.CheckFence(tx, lease)` with the engine's lease on `ingest/<chain id>`. `ErrFenced` ends the engine:
   another process owns the chain now, or an operator revoked the lease (7.7).
2. `SELECT ... FROM ingest_cursors WHERE chain_id = $1 AND stream = 'live' FOR UPDATE`. `next_block` must equal `from`
   and the stream must be `active`; otherwise roll back and start the cycle from fresh state. The cursor's filter
   fingerprint must be that of the filter the range was read with; otherwise roll back and end the run (7.5).
3. `BlockWindowWriter.Append` the log-block headers and the anchor that lie above the finalized block.
4. Insert the logs: `INSERT ... ON CONFLICT (chain_id, block_hash, log_index) DO UPDATE SET canonical = TRUE,
   orphaned_at = NULL WHERE NOT raw_logs.canonical`. A log that is already stored and canonical is left alone; a log
   whose block was orphaned and is canonical again is restored.
5. `BlockWindowWriter.SetPosition`, and `SetStatus` when the status changed.
6. `LogSink.Project`, once, with a `core.Change` that carries the batch (every log of the range, new or not, with the
   recorded finalized height and the block time of the recorded head) and the position just recorded (head, safe and
   finalized blocks, the same three of the position recorded before, and when that one was recorded).
7. If the finalized block advanced: `BlockWindowWriter.Prune` through the finalized height.
8. Advance the cursor to `to + 1`.
9. Commit.

When there is nothing to read (`from > head`) the engine still records the position, in a transaction that consists of
steps 1, 2, 5, 6, 7 and 9, at most once per poll; its `Change` has no batch. A backfill segment is written by the same
transaction without steps 3, 5 and 7, against its own cursor, and its `Change` has no position: its batch carries the
finalized height and the head's block time as `chain_state` holds them in that transaction.

The sink is called once per transaction, with everything the transaction changes for the chain, so that it can take
its own locks in one pass after the engine's (22.4). No transaction of the engine calls it twice.

Every insert that references `chains` takes a key-share lock on the chain's row. No statement of the service takes a
lock that conflicts with it (6.2), so those locks are not part of the order. The one exception is the change of a
stored chain's name or selector at start-up, which an operator has to ask for and makes while nothing else runs
(29.2).

Either all of this happens or none of it. A crash before the commit leaves the cursor where it was, and the range is
read again on restart; because inserts are keyed by the log's identity and the sink is idempotent, reading a range twice
changes nothing. This is how at-least-once reading becomes exactly-once state.

A failed cycle is retried, whatever the error, after a pause drawn evenly from `[0, min(10s, 200ms * 2^n)]`, where n
counts the failures in a row: full jitter as in 5.2, with bounds that are constants of the engine and not settings. So
are the pauses of steps 1 and 2. What differs is whether the
failure counts against the range. Only the range's own work can count: reading it (7.2 steps 5 and 6), the write
transaction and the sink. A failure of anything else in a cycle (the pin, the observation, a second opinion, a
transaction that records only a position or an incident) is retried after the pause and never counts, whatever its
kind; when observations keep failing the chain becomes `degraded` (7.7). Of the range's own work, a failure that says
nothing about the range does not count: `KindTransient`,
`KindRateLimited` and `KindCanceled` (the database or a provider is unavailable, or the process is shutting down), and
a read the provider could not serve consistently (`KindNotFound`, `KindInconsistent`: a backend that lags behind the
one that answered the observation, or a chain that moved between two calls), after which the cycle observes again; if
it persists the chain becomes `degraded` (7.7). Those two kinds excuse a provider's answer and nothing else: from the
write transaction or the sink they count. What a provider refuses as a span or as a method is the business of 7.2
step 5 and of 7.6. Any other failure of the read, of the write transaction or of the sink counts,
including `KindUnknown`: it is not known to pass by itself. One transient database error counts as well: a statement
of the write transaction that the server cancelled for running longer than `coord.TxStatementTimeout`
(`store.IsStatementTimeout`). It says the range is more work than one transaction may do, so the span is halved (7.6).
While halving can still help it does not count; once the span is a single block it counts, and the stream halts like
any other range that keeps failing instead of retrying for ever.
After `PoisonAttempts` consecutive counted failures on the same range the stream halts (`status = 'halted'`,
`halt_kind = 'range_failed'`, with the reason). When it is the live stream, the chain is set to `halted` and a
`chain_halted` incident opens under the chain's key. A backfill stream that halts leaves the chain's status alone
(7.7) and opens a `chain_halted` incident of its own, of severity `warning`, under the chain's key followed by `/` and
the stream's name: while it stands the range is unread, and when the stream reaches into the live stream's range the
chain stays catching up (25.1). The engine never skips a range to get past an error; 7.7 says how a halted stream
resumes.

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
timestamps, and its head is at or above the recorded finalized block. One that is behind is released and the next is
asked (`PinOther` avoiding both). One whose observation fails for a reason that passes (`KindTransient`,
`KindRateLimited`) is asked again after the pause of 7.3 and is not counted as absent: a halt needs an answer, not a
timeout. The engine does not wait for that answer inside one cycle for ever: after `SecondOpinionAttempts` (3, a
constant of the engine) such failures in a row it releases its pins and starts the loop again, having changed
nothing. For 7.7 the observation of that cycle did not succeed, so a chain that stays in this state becomes
`degraded`. A provider agrees with the record when its observation reports no reorganisation
beyond finality: with its head at or above the recorded finalized block, such an observation has compared that block,
or a stored block that descends from it, with what the provider serves (6.3). What the provider's own
`finalized` tag says plays no part, because a tag that is behind contradicts nothing.

- A current second provider agrees with the recorded finalized block: the first one was wrong. `Distrust` it and
  carry on with the second provider. Its observation is used only if it is not stale by the rule of 7.2 step 2;
  otherwise the engine writes nothing from it and observes again. Nothing halts. Should it be the second provider that was wrong, the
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
each time it starts running under a newly acquired lease, and it comes from contract discovery (21.2). It always has
at least one address: a chain whose discovery has confirmed no contract yet has no engine. The filter is stored with
the live cursor, normalised and in the JSON form of `core.LogFilter` (25.1 looks addresses up in it), together with
its fingerprint. When the filter an engine is started with differs from the stored one:

- addresses or signatures were only removed: store the new filter, nothing else;
- otherwise: in one transaction store the new filter on the live cursor and create backfill streams over
  `[live.from_block, live.next_block - 1]`, with a filter of just the added addresses when the signatures are
  unchanged, and the whole new filter when they are not.

A run of the engine reads with one filter from beginning to end. When discovery changes the filter, the run is
cancelled and **joined**: its live loop, its backfill workers, its reconciler and its enrichment worker have all
returned, and the lease has been released, before the next run stores the new filter. A write of the old run can
therefore not commit after the new filter was stored, which would move the cursor past blocks that were read without
the new addresses and are not in the backfill range either. Two checks stand behind the join, for the cases it cannot
cover (a second process, a defect): the next run holds the lease under a new fencing token, so a late write fails its
fence check; and every write transaction of the live loop and of the reconciler compares the fingerprint on the live
cursor, which it has locked, with that of the filter it read with, and rolls back when they differ.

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
- The range span adapts, by these rules. `good` is the span of the stream's last successful read that the head did
  not cut short, on whichever provider. A read that ends at the head is shorter than the span asked for and says
  nothing about what a provider accepts; a stream without a full read has no `good` and halves.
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
- A block is never split. Its logs are stored and projected in one transaction, because a block is what a
  reorganisation takes back. A block that holds more matching logs than one transaction can process within
  `coord.TxStatementTimeout` therefore halts the stream as a range that keeps failing (7.3), with that reason. The
  remedy is a longer timeout, after which the stream resumes at its next retry (7.7). This is a stated limit.

### 7.7 Status, halting and resuming

`chain_state.status` is `syncing` while the live stream is more than `LiveLagBlocks` behind the head, `live` otherwise,
`degraded` when no observation has succeeded for `DegradedAfter` (a stale one, 7.2 step 2, does not count as a
success) or the head has not advanced for `HeadStallAfter` (zero turns that check off), and `halted` while the live
stream is halted. It is `unknown`, with the reason, before
the first position is recorded and while the chain's first contract discovery has not succeeded (21.2).

A stream halts for one of two reasons, and they end differently.

- **A range that keeps failing** (`range_failed`, 7.3). The engine tries the range again every `HaltedRetryInterval`,
  once each time. The first success makes the stream active again and resolves its incident. A success is a range written by the
  transaction of 7.3. A position recorded while there is nothing to read is not one, and neither is a rollback: both
  leave the halt as it is, and after a rollback the range to try begins where the rollback put the cursor. Deploying
  a fix, or the disappearance of whatever made the range fail, is all the recovery needs.
- **A finality violation** (`finality_violation`, 7.4). Nothing is retried. The stream stays halted until an operator
  runs `sentinel chain resume --chain <name>`, which is the record that someone looked. On its own the command
  re-activates the stream, which is enough when the cause was a provider that has since been removed or repaired. With
  `--rewind-to <block>` it first discards everything above that block, including blocks recorded as final: it runs the
  rollback of 7.4 with that block as the ancestor (taking the orphaned blocks from `raw_logs`, since the window no
  longer holds them), calls `BlockWindowWriter.Rewind`, and sets the cursor to the block after it. That is the
  recovery when the finality policy was wrong and has been corrected in the configuration. The block is written in
  decimal and must be below the recorded finalized block, which is the one in doubt. The stored record at and below it
  must also be the chain the asked provider serves: the command asks the provider for the header at the height of the
  highest block at or below it that holds a canonical row in `raw_logs`, and refuses when the hashes differ, because
  what was derived at or below the block would then not stand; `chain inspect` names the highest block that passes.
  A backfill worker may store a block between that question and the transaction, so the command reads the stored
  block again inside the transaction, after the lease is revoked (from then on no holder can store anything before
  the transaction ends), and refuses when it is not the block it compared.
  Naming it is the operator's statement that the chain up to and including it is still final: what was derived at or
  below it stands, and the chain continues as one followed for the first time from the next block. The recorded safe
  and finalized blocks are cleared until the next observation, so the first position that reaches the sink after a
  rewind carries no previous finalized block; the sink keeps what it already has (a fact it has recorded is never
  derived a second time). The verified height is lowered to that block if it was above it, and reconciliation carries
  on from there: what it had already verified is not read again.

  A rewind reaches the backfill streams too. One whose range ends above the block becomes active with
  `next_block = min(next_block, max(from_block, block + 1))`, takes the block time of the provider's head at that
  moment as its `created_head_time` (7.1), and has its incident resolved if it had halted; one that ends at or below
  the block is left as it is. When the block is below the live stream's first block, the live cursor is set to that
  first block: `from_block` stays what it is (7.1), `from_block_time` is read again from the provider, and what lies
  between is history that the backfill streams covering it read again.

  Choosing the block is the operator's decision, and `sentinel chain inspect --chain <name>` supplies the evidence for
  it. The command changes nothing: it walks the block hashes stored for the chain downward from the recorded finalized
  block (that block's own recorded hash first, then the blocks that hold canonical rows in `raw_logs`), asks a
  provider for the header at each height, and prints the highest stored block the provider still serves with the same
  hash, together with the first one it does not. The former is the natural argument for `--rewind-to`. When it is the
  recorded finalized block itself, the provider contradicts nothing that is stored, and what the evidence supports is
  a resume without a rewind.

  Both commands ask one provider and no other: the one named with `--provider <name>`, or the first provider the
  configuration resolves for the chain (29) when the option is absent. `chain inspect` prints its name with the
  evidence, and `chain resume --rewind-to` takes its headers from it; `chain resume` without a rewind asks no
  provider. Nothing fails over inside a command: evidence that could have come from either of two providers says
  nothing about either. A provider that does not answer fails `chain resume`, which then changes nothing, and leaves
  `chain inspect` without a conclusion, which it says.

`chain resume` acts on the live stream. It runs as one transaction that, in this order, calls `LeaseManager.Revoke` on
the chain's lease, locks the cursor, refuses a stream that is not halted (rolling everything back, the revocation
included), makes its changes and resolves the chain's incident; a backfill stream halts only for a range that keeps
failing, and resumes by itself. The lease row comes first because it is first in the lock order of 7.3: an engine
holds it before it asks for the cursor, and a command that took them the other way round could deadlock with it. The
revocation is what makes the command safe to run while engines are up: whichever process holds the lease fails its
next fence check or renewal, drops what it has in memory, and the next holder starts from the stored state. A refusal,
and a failure before the transaction, change nothing, and the command says so. When the command cannot learn whether
its transaction was committed (the connection to the database is lost at that moment), it says that instead: the
transaction is all or nothing, and the chain's status tells which.

## 8. Finality reconciliation

Reading at the head is fast and can be wrong in the ways section 6.4 describes; reading final blocks is slow and
authoritative. The reconciler closes the gap: once blocks are final it reads them again and compares.

It runs inside the chain engine, under the same lease. For each pass:

1. `from = verified + 1` (initially the live stream's `from_block`), `to = min(from + span - 1, finalized,
   live.next_block - 1, owed - 1)`, where `owed` is the lowest `next_block` among the chain's back-fill streams that
   are not complete and end at or above `from`. Nothing to do when `from > to`. A range that a back-fill stream has
   not read yet was stored without what that stream adds (7.5), and comparing it with the whole filter would report
   the stream's own work as a difference: the reconciler follows behind back-fill. `span` is the reconciler's own;
   it adapts by the rules of 7.6 and shares nothing with the live stream's.
2. Read `Logs(filter, from, to)` and the log-block headers, as in 7.2, through `PinOther` avoiding the provider the
   live stream reads with, so that this read comes from a different provider than the one the store was written
   from. The read also takes the header of every height at which the store holds a canonical log of the filter and
   the read returned none, and of the recorded finalized block when the range reaches it, so that every block hash
   the store holds for the range can be compared with the chain's. With a single usable provider (`ErrNoProvider`)
   the pinned one is read again; the pass is then a check against what the provider says now that the range is
   final, which still covers the case in 6.4.
3. Compare with the stored canonical logs of the range that match the filter (address and first topic), by identity
   (block hash, log index) and content. Stored logs of an address that has left the filter (21.2) are not the
   reconciler's business: the read does not return them, and their absence from it says nothing.
4. If they are equal: record a `match` and move `verified` to `to`.
5. If they differ: read the range a second time, through a provider other than that of the first read and, where
   there is a choice, other than the live stream's (`PinOther` avoiding both, then avoiding the first; with no other
   provider, the first again). Every other attempt at a range that ended `inconclusive` asks `PinOther` to avoid the
   first only, so that the live stream's provider is heard as well.
   - The second read equals the first: the difference is confirmed, and step 6 says what is done about it.
   - The second read equals the store, came through another provider than the first, and every log of the first
     read is one the store has: the record stands. Another provider has shown every stored log again, and the first
     one left some out or altered them. `Distrust` the first provider, record a `match` and move `verified` to `to`.
   - Anything else: record `inconclusive`, change nothing, and read the range again after `ReconcileInterval`, and
     after twice as long each time it ends `inconclusive` again, up to 32 times the interval. This includes a first
     read that holds a log which neither the store nor the second read has. Leaving a log out is the common fault
     of a provider and inventing one is not, so such a log is neither added on one provider's word nor dismissed on
     another's. One bad answer from a provider must not be able to destroy good data, nor to end the search for a
     log that was missed.
6. What is done about a confirmed difference depends on what it is.
   - **Another block.** At some height the reads report another block hash than the store holds: that of a stored
     canonical log, or that of the recorded finalized block. By 6.4 everything stored at or below the finalized
     block is final, so this is not a gap in the record of a block: it is a reorganisation beyond finality that was
     found late, and reconciliation never replaces a final block. Two providers contradict the record, or the only
     one does, which is the last case of 7.4, and the engine does what it does there, except that there is no
     observation to record in `reorgs`: in one transaction that begins with `CheckFence` and locks the live cursor
     it halts the live stream (`halt_kind = 'finality_violation'`), sets the chain to `halted`, opens a
     `reorg_beyond_finality` incident with each height, both of its hashes and the providers as evidence, and
     records the run as `inconclusive`. Nothing in the range is repaired. `chain inspect` and `chain resume` (7.7)
     are the way on, and the range is read again once the stream has been resumed.
   - **The record of a block is incomplete or wrong**, and every block hash agrees. When the two reads came through
     two different providers, the store is repaired as described below. When both came through the same provider,
     only logs that the store lacks are added: a provider that answers incompletely twice must not be able to
     remove what was stored. If such a pass also found a stored log that the chain does not have, or one with other
     content, it records `inconclusive` and changes nothing.

   The repair is one transaction that begins with `CheckFence`, locks the live cursor and compares its filter
   fingerprint (7.5). Every block hash that appears in a difference is **affected**. Mark all stored logs of
   affected block hashes that the chain does not have as non-canonical; insert the chain's logs at the affected
   heights with source `reconcile`; call `LogSink.Project` once, with the affected blocks as `Reverted` and the
   confirmed read of the whole range as the batch, so that the derived state of those blocks is rebuilt from what
   the chain has; record a `repaired` run with the counts; open a `reconciliation_mismatch` incident with the range
   and the log identities as evidence; move `verified` to `to`. What an affected block had derived from logs of an
   address that has since left the filter is not rebuilt, because the read does not return those logs; the stored
   logs stay as they are. This is a stated limit.

`chain_state.verified_number` is therefore a statement about data quality: every block at or below it was read at least
twice, at least once after it became final, and the store matches.
The exception is what a back-fill stream stores at or below it afterwards: those logs were read once, after
their blocks were final (7.5).

Counting. A log whose identity is stored with other content counts once as missing and once as extra. A run that
ends `inconclusive` records the counts of its first read against the store.

A pass that fails (a read that cannot be made, a repair that does not commit) is retried with the pauses of section
11 and a smaller range. It never counts against the live stream and never halts it. `verified_number` stays where it
was, and its distance to the final block shows in the metrics of section 16.
The pauses pass between passes: the live loop never waits for the reconciler, and the next pass is due when the
pause is over. A read that a provider refuses for its size shrinks the reconciler's span and not the live stream's.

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
  `ErrClaimLost`; `Ack` skips such a message. So that one message is not in flight twice, a worker gives a delivery
  `DeliveryTimeout`, counted from the claim, and then as long again to record how it ended (`Ack`, `Retry` or
  `Bury`). `DeliveryTimeout` may be at most half of `OutboxVisibility` (the configuration is rejected otherwise), so
  both are over before another worker can claim the message. A delivery that ran out of time has failed and is
  retried like any other failure. A worker that could not record the outcome in its time gives the message up, and
  it becomes due again when the visibility period ends.
  A consumer name identifies one worker of one process run. The table cannot tell two claims by the same name apart,
  so a worker never acknowledges, retries or buries a message it has given up.

### 9.3 Incidents

`core.IncidentStore`, table `incidents`. `Open` opens an incident or refreshes the one already open for the same
`(kind, key)`; a partial unique index guarantees there is only one. `Resolve` closes it and records why
(`core.IncidentResolution`): `cleared` when the condition no longer holds, `expired` when the condition still held and
its evidence grew older than the rule that raised it looks back (25.2), so that nobody reads the end of an alert as
the end of a problem. Both run in the caller's transaction and enqueue an outbox message when the incident changes
state, so an alert is sent if and only if the incident transition committed.

A refresh replaces the severity, title, summary and evidence of the open incident. The row also keeps the highest
severity the incident has had: `peak_severity` is written when a refresh lowers the severity and only rises
afterwards, and it is empty while the present severity is the highest. The messages have topic `incident`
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
`core.PruneFunc`, a function that runs in the caller's transaction and takes the time of the call, the cutoff time and
the batch limit: `coord.PruneOutbox(ctx, tx, now, cutoff, limit) (deleted int, err error)`, and likewise
`ingest.PruneReconciliationRuns`,
`ingest.PruneOrphanedLogs` and `lifecycle.PruneOrphaned`. `internal/maintenance` imports none of those packages: the
program's wiring hands it the four functions, each with the name of its table and its retention period. It runs them
in a fixed order, event rows before the raw logs of the same age, each call in a transaction of its own that begins
with `CheckFence` on the retention lease. The job reads its clock once per call: `now` is that reading and `cutoff` is
`now` less the retention period. A function that changes a row it keeps stamps the change with `now` (22.6).

A pass begins every `RetentionInterval`. Within a pass a function is called again, each time in a new transaction,
until a call deletes fewer rows than `RetentionBatch`, so a backlog of any size is worked off in bounded
transactions. A function that fails is counted (`sentinel_retention_errors_total`), ends its own turn in this pass
and does not stop the others.

## 10. Projection seam

`core.LogSink` is the boundary between this foundation and everything that understands CCIP. It has one method,
`Project`, which the engine calls once in every transaction that changes what is known about a chain, with a
`core.Change`: the blocks that stopped being canonical, the canonical logs of the range just stored, and the position
just recorded (head, safe and finalized block, with those of the position before). Any of the three can be absent.
The call happens inside the transaction in which the engine records the same facts. The sink's obligations
(idempotent, order-insensitive across chains, reversible, no side effects outside the transaction) are stated on the
interface; section 22 says how the message projector meets them.

## 11. Failure model

| Failure | What happens | Why it is safe |
|---|---|---|
| Process killed at any point | The open transaction rolls back. On restart the engine re-acquires the lease and re-reads from the cursor. | Cursor, logs and derived state commit together (7.3). |
| A panic in the process | It is a defect and is not recovered: the process exits with a non-zero status. Its supervisor starts it again; until then its leases expire and another process takes over (section 4). A panic while serving one API request ends that request only. | As for a killed process: nothing is held in memory that the store does not hold. |
| A stored log is written again (a range read again after a rollback orphaned blocks that are still canonical, after an operator's rewind, or where backfill and live ranges overlap) | The insert conflicts on the log's identity; the sink sees it again. | Primary key `(chain_id, block_hash, log_index)`; idempotent sink. |
| A provider repeats a log within one answer | The client refuses the whole answer (`KindInconsistent`, 5.1): nothing of it is stored, and the range is read again, through another provider where there is one. The fault counts against the provider's circuit. While every provider of a chain repeats, the chain's cursor does not move. | An answer that contradicts itself is never stored (5.1). |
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
| One provider returns a wrong answer for a final range | A second read through another provider contradicts it. When the wrong answer left out or altered what is stored, the provider is distrusted and the pass is a match. When a read holds a log that nobody else has, the pass is inconclusive and repeated. Nothing in the store changes. | Section 8, step 5. |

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

Block times are another clock, one per chain, and the service does not own it. Where the document compares times it
says which clock each comes from. Differences between two block times of one chain, and between two readings of the
service's clock, are used freely. A block time of one chain is compared with a block time of another in one place, the
lateness rule of 25.1, and there the comparison assumes that the two chains' clocks agree to within seconds, which
block producers of public networks keep to because a block with a timestamp far from real time is rejected. The
thresholds that rule works with are minutes.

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
// Lookups for adapters that put an Upstream on a wire. They read the upstream's current view, are not
// ChainClient calls, consume no scripted failure, run no OnCall hook and are not recorded.
func (u *Upstream) HeaderByHash(hash core.Hash) (core.Header, bool)
func (u *Upstream) HeaderByNumberUnrecorded(number uint64) (core.Header, bool)
func (u *Upstream) HeaderForLog(hash core.Hash) (core.Header, bool)       // in the view SplitReads takes logs from
func (u *Upstream) LogsAvailable(f core.LogFilter, from, to uint64) ([]core.Log, error) // `to` need not exist yet
func (u *Upstream) RangeLimit() uint64                                    // the limit MaxRange set; 0: none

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
on `127.0.0.1:0`, including batches, EIP-1898 block parameters and `eth_call`. It is what the client of section 5 and
the real binary are tested against.

```go
func New(t testing.TB, upstream *testkit.Upstream, opts ...Option) *Server // listening; closed when the test ends
func (s *Server) URL() string
func (s *Server) Stop()                                    // refuse connections and wait for every handler
func (s *Server) Start()                                   // serve again on the same address
func (s *Server) Requests() []Request                      // every HTTP request received, in order
func (s *Server) Reset()                                   // forget the recorded requests
func (s *Server) Fault(method string, fault Fault, times int)        // the next `times` requests of a method
func (s *Server) FaultUntilCleared(method string, fault Fault)
func (s *Server) ClearFaults()
func (s *Server) RefuseBatches(style BatchRefusal, times int)
func (s *Server) RefuseBatchesUntilCleared(style BatchRefusal)
func (s *Server) ClearBatchRefusals()

// Faults: one wire-level failure each. `BatchMethod` as the method scripts a fault for batch requests.
func HTTPStatus(status int, retryAfter string, body ...string) Fault
func JSONRPCError(code int, message string, data any) Fault
func InvalidJSON(body string) Fault
func TruncatedBody(after int) Fault                        // the first `after` bytes, then the connection closes
func OversizedBody(bytes int) Fault
func HeldResponse(hold *Hold) Fault                        // answered when the test releases the hold
func Disconnect() Fault                                    // the connection closes without a response
func UntilCleared(fault Fault) Fault

// Options: the same scripts, set before the first request, and the server's identity.
func WithFault(method string, fault Fault, times int) Option
func WithBatchRefusal(style BatchRefusal, times int) Option  // BatchErrorObject, BatchHTTP400, BatchInvalidRequest
func WithBatchMutation(m BatchMutation, times int) Option    // BatchOmitResponse, BatchReverseResponses, BatchOmitID
func WithEIP1898Refusal(times int) Option                    // refuse the block-hash form of a block parameter
func WithChainID(id core.ChainID) Option                     // answer eth_chainId with another chain's id
func WithBlockTimestamps() Option                            // add `blockTimestamp` to every log, as some nodes do
```

- Each request consumes exactly one operation of the upstream, so failures scripted on the upstream (`Fail`,
  `MaxRange`, `MaxResults`, `DisableTag`) reach the wire. A classified error is sent in a form the client of section 5
  classifies back to the same kind: `KindTransient` as HTTP 503, `KindRateLimited` as HTTP 429 with `Retry-After`,
  `KindRangeTooLarge` and `KindResponseTooLarge` as provider-style JSON-RPC errors, `KindUnsupported` as -32601, a
  block or transaction that does not exist as `null`. `KindInconsistent`, `KindFatal` and `KindCanceled` are the
  client's own conclusions and cannot be scripted onto a wire; meeting one fails the test.
- A scripted count is a count of HTTP requests: a batch consumes one, whatever it holds.
- `Stop` returns only when no handler is running, so a test can read `Requests` and the upstream's `Calls`
  afterwards without a race.

`internal/testkit/faultproxy` is a TCP proxy for any backend (PostgreSQL in particular):

```go
func New(t testing.TB, backend string) *Proxy              // listening on 127.0.0.1:0; closed when the test ends
func (p *Proxy) Addr() string
func (p *Proxy) CutAll(opts ...CutOption)                  // close established connections; ResetConnections(): by RST
func (p *Proxy) RefuseNew()                                // reset new connections; the address stays bound
func (p *Proxy) Down(opts ...CutOption)                    // RefuseNew and CutAll, atomically
func (p *Proxy) Up()                                       // end refusal and every hold
func (p *Proxy) Hold()                                     // keep connections open and deliver nothing
func (p *Proxy) HoldToBackend()
func (p *Proxy) HoldToClient()
func (p *Proxy) Restore()                                  // deliver what was held, in order
func (p *Proxy) Active() int
func (p *Proxy) AwaitActive(ctx context.Context, n int) error
func (p *Proxy) Parked() ParkedBytes                       // bytes held in each direction
func (p *Proxy) AwaitParked(ctx context.Context, n int) error
func (p *Proxy) BackendDialFailures() int
```

Held bytes are buffered and delivered by `Restore`, in order, unless `CutAll` discarded the connection. A cut alone
can miss a connection that is still being set up; `RefuseNew` followed by `CutAll`, or `Down` kept in effect, cannot.
Every wait in both packages takes a context, so that a test can bound it.

## 15. Build and verification

Everything is driven by `make`; continuous integration calls the same targets and nothing else. The Makefile un-exports
`GOROOT` and takes its file lists from `git ls-files`, so untracked local files are never formatted, linted or scanned.
Tools (linter, vulnerability scanner, secret scanner, code generators) are pinned to exact versions in the Makefile and
run without a system-wide install.

| Target | What it does |
|---|---|
| `make verify` | The gate: format check, `go vet`, lint, build, unit tests with the race detector and shuffled order. Needs PostgreSQL (`make test-db-up`). |
| `make test` | Unit tests only. |
| `make integration` | The reliability suite (32.4): the real binary against the JSON-RPC test server and PostgreSQL. Runs serially. Its tests are in `test/integration` behind the build tag `integration`. |
| `make e2e` | The end-to-end scenarios (32.3) on two local development chains with the contracts of `contracts/`. Needs Foundry. Its tests are in `test/e2e` behind the build tag `e2e`. |
| `make contracts-build`, `make contracts-test` | Compile and test the contracts of `contracts/` with Foundry. |
| `make bench`, `make bench-report` | The benchmark (section 33): raw results to `bench/results/`; `docs/benchmarks.md` rendered from them. |
| `make security` | Vulnerability scan of dependencies; secret scan of the working tree and of the git history. |
| `make generate`, `make generate-check` | Regenerate code from `api/openapi.yaml`; fail if the committed output is stale. |
| `make live-check` | Opt-in and the only target that uses the internet: discovery and a short read against public endpoints (32.5). |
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
| `sentinel_rpc_provider_distrusted_total` | counter | `chain`, `provider` |
| `sentinel_rpc_method_unavailable` | gauge (0 or 1) | `chain`, `provider`, `method` |
| `sentinel_chain_head_block`, `sentinel_chain_safe_block`, `sentinel_chain_finalized_block`, `sentinel_chain_verified_block` | gauge | `chain` |
| `sentinel_chain_head_timestamp_seconds` | gauge | `chain` |
| `sentinel_chain_status` | gauge (0 or 1) | `chain`, `status` |
| `sentinel_chain_info` | gauge (always 1) | `chain`, `data_source` (`live`, `simulated`) |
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
| `sentinel_role_restarts_total` | counter | `name`: the lease name of a leased role, otherwise the component's name (section 4) |
| `sentinel_outbox_pending`, `sentinel_outbox_oldest_pending_age_seconds` | gauge | `topic` |
| `sentinel_outbox_delivered_total`, `sentinel_outbox_retries_total`, `sentinel_outbox_buried_total` | counter | `topic` |
| `sentinel_incidents_open` | gauge | `kind`, `severity` |
| `sentinel_retention_deleted_rows_total`, `sentinel_retention_errors_total` | counter | `table` |
| `sentinel_db_pool_acquired_connections`, `sentinel_db_pool_idle_connections`, `sentinel_db_pool_max_connections` | gauge | |

The gauges of a chain's position and status (`sentinel_chain_head_block` to `sentinel_chain_status`) come from a
collector in `internal/chain` that reads `chain_state` when it is scraped, so every process reports the committed
values, whichever process holds the chain's lease. The same collector reports `sentinel_chain_info` for every
enabled chain of table `chains`, so that an operational dashboard can say which of its figures come from simulated
chains (31). `sentinel_chain_reorgs_total` and
`sentinel_chain_finality_violations_total` count detections by observations; the `reorgs` table is the record of
events. The depth histogram takes ordinary reorganisations only. An observation that ends because its context was
cancelled is not counted.

A gauge that describes work a process does under a lease is exported by that process only while it does the work:
the position, lag and span of a chain's ingestion, and the health, circuit and head of its providers. When the run
ends the values are removed, so that a former holder does not go on reporting its last ones beside the current
holder's. Counters stay.

The metrics endpoint serves what it can. A collector that reads the database can fail while the database is down,
which is when the other metrics of the process are needed most: the endpoint's handler continues past a collector
that fails (`promhttp.HandlerOpts.ErrorHandling` is `ContinueOnError`), so such a failure costs that collector's
series and nothing else.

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
| `ingest.ReconcileInterval` | 30s | Delay between reconciliation passes when there is nothing to do, and the first delay before a range that ended `inconclusive` is read again (section 8, step 5). |
| `coord.LeaseTTL` | 30s | Renewed every third of it. |
| `coord.StandbyInterval` | 5s | How often a process that does not hold a lease tries to acquire it; jittered by ±10%. |
| `coord.TxStatementTimeout` | 10s | Statement timeout inside a protected transaction. |
| `coord.OutboxVisibility` | 60s | How long a claimed message is hidden. |
| `coord.DeliveryTimeout` | 20s | What a delivery has from its claim, and again what recording its outcome has; at most half the visibility period. |
| `coord.OutboxMaxAttempts` | 10 | Before a message is buried. |
| `maintenance.OutboxRetention` | 7 days | Delivered messages. |
| `maintenance.ReconcileRunRetention` | 7 days | Reconciliation runs that matched. |
| `maintenance.OrphanedLogRetention` | 30 days | Raw logs that are no longer canonical. |
| `maintenance.RetentionBatch` | 5,000 rows | Deleted per transaction. |
| `maintenance.RetentionInterval` | 10m | Between two passes of the retention job (9.4). |
| `registry.RefreshInterval` | 5m | Contract discovery is repeated (21.1). |
| `registry.StatusInterval` | 60s | Lane status is read (21.3); the Router's list of OffRamps is read again and unconfirmed pairs are checked (21.1). |
| `lifecycle.MaxObservationGap` | 30s | Two recorded positions further apart than this do not bracket a moment (22.3). Refused below twice the largest `ingest.PollInterval`. |
| `lifecycle.AdvanceBatch` | 5,000 rows | Facts recorded per table at one position (22.4 step 3). |
| `lifecycle.MaxRootSpan` | 4,096 | A 1.6 commit root that covers more sequence numbers is quarantined (20.6). |
| `lifecycle.EnrichAttempts` | 5 | Tries to fetch the transaction of an execution (section 27). |
| `lifecycle.EnrichRetryBase` | 15s | The pause before the second try; it doubles with each further one (section 27). |
| `ExpectedFinality`, `FinalityStallAfter` | per chain | Section 24. |
| `alert.EvaluateInterval` | 30s | Between evaluations of the rules (25.2). |
| `alert.DelayedAfter`, `alert.StalledAfter` | 15m, 2h | For every lane unless overridden for one (25.1, section 29). `DelayedAfter` is at least one minute and at most `StalledAfter`. |
| `alert.DelayedLookback` | 7 days | `messages_delayed` looks at messages that became ready within this time (25.3). |
| `alert.FailedAfter`, `alert.FailedLookback` | 10m, 24h | `executions_failed` counts a failure that has stood for the first and is younger than the second (25.3). |
| `alert.CommitExecutionBudget`, `alert.CommitLookback` | 1h, 7 days | `commit_unexecuted` (25.4). |
| `alert.EvidenceLimit` | 20 | Message ids listed in an incident. |
| `alert.ScanLimit` | 10,000 | Candidates a message rule reads per lane and evaluation (25.3). |
| `api.QueryTimeout` | 5s | Per request, and per write to a client of the event stream (28.6). |
| `api.FlagScanLimit` | 10,000 | Candidates examined for a flag filter or a flag count (28.2). |
| `api.CommitRootLimit` | 20 | The most commit roots of each kind (in force, and taken back by a reorganisation) that a message's detail reads, the newest first. Further ones are not shown. |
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
| CCIP 1.5 and earlier | A small and shrinking set of lanes. | Not indexed. A ramp of such a version is recorded as unsupported with the reason `older_version`; it is the expected case and raises no incident (21.1). |

**What can be seen.** Five event types carry everything the service knows about a message (section 20).

| Stage | 2.0 | 1.6 |
|---|---|---|
| Sent | `CCIPMessageSent` on the source OnRamp | `CCIPMessageSent` on the source OnRamp |
| Source finality reached | Not an event. Inferred from the position of the source chain (22.3). | Same. |
| Committed | Does not exist. | `CommitReportAccepted` on the destination OffRamp: a Merkle root over a range of sequence numbers. |
| Verified | Happens off-chain, at the verifiers the message names. The default Committee Verifier leaves nothing on either chain before execution; its proofs appear in the calldata of the execution. The protocol does not forbid a verifier that writes to a chain, and the service reads no signal of any particular verifier. **Not observed.** | Covered by the commit. |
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
| anything else | `finalized` | unassigned flag bits; the default Committee Verifier falls back to finality, and so does the service |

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
destExecData)[]`. The destination selector and the sequence number in the header must equal the topics. The receiver
is kept as emitted, in the destination's encoding. A 1.6 send does not name the source token, only the pool.

The message id in the header is checked as the id of a 2.0 send is: the decoder computes it again from the event and
the address that emitted the log, the way the OnRamp computed it (`Internal._hash` and `OnRamp.sol` of the 1.6.0
contracts, `docs/research/chainlink-ccip.md`), and a different result fails the decode. With `abi.encode` in its
standard form and every `keccak256` over the bytes shown:

```
metadata  = keccak256(abi.encode(keccak256("EVM2AnyMessageHashV1"),
                                 uint64 sourceChainSelector, uint64 destChainSelector, address onRamp))
fixed     = keccak256(abi.encode(address sender, uint64 sequenceNumber, uint64 nonce,
                                 address feeToken, uint256 feeTokenAmount))
messageId = keccak256(abi.encode(bytes32(0), metadata, fixed, keccak256(receiver), keccak256(data),
                                 keccak256(abi.encode(tokenAmounts)), keccak256(extraArgs)))
```

`onRamp` is the emitting contract, `sourceChainSelector` the one in the header, `bytes32(0)` the leaf domain separator
of the Merkle tree the message later becomes a leaf of, and `tokenAmounts` is encoded again from the decoded values,
not cut out of the log. `feeValueJuels` and the header's own `messageId` are not part of the hash. The formula does
not depend on the destination's chain family: it is the source contract that computes it.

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
- A dynamic value is padded with zero bytes to a whole word, and the data holds nothing after the furthest part its
  layout reaches. Bytes left over are refused for every event alike.
- Where an array locates its elements by offsets (an array of `bytes`, or of tuples with a dynamic member), the
  elements lie inside the data in the order of the array: the first begins at or after the end of the offsets, and
  each of the others at or after the end of the one before it, counted with its dynamic members and their padding.
  An encoding whose offsets name one element twice, go back, or let two elements share bytes is refused, although a
  lenient reader could follow it: no encoder writes one, and it is how a short input could be made to stand for a
  long one. The cost of reading an input is thereby bounded by its length.
- Sequence numbers above `2^63 - 1` are refused: they are stored as signed 64-bit integers, and no lane will reach
  them.
- No input makes a decoder panic, read outside its input, or allocate more than a small multiple of the input's
  size. This holds for the logs and for the return data of the view calls of section 21, which the same rules
  decode, and both are fuzz targets.

A decode that fails returns a `*ccip.DecodeError` with one of these reasons. The reason is also the `reason` column of
the quarantine (20.7) and the label of its metric.

| Reason | Meaning |
|---|---|
| `topics` | Wrong number of topics, or an indexed value with bytes above its width. |
| `layout` | An offset, a length or a word of the data lies outside it or has bytes above its width; a packed field runs past the buffer or leaves bytes over. |
| `message_id` | The message id computed from the event is not the one it carries: the hash of the encoded message for 2.0 (20.2), the hash of 20.5 for 1.6. |
| `mismatch` | A field of the data disagrees with the topics or with the emitting contract (20.2 checks 2 to 4; the 1.6 header). |
| `value` | A value the contract cannot emit or the service does not store: an execution state other than 2 or 3, a sequence number above `2^63 - 1`, `minSeqNr > maxSeqNr`, a token transfer of unknown version. |
| `chain_selector` | Set by the projector, not the decoder: the send names another source chain than the one it was read from (22.1). |
| `root_span` | Set by the projector, not the decoder: a commit report holds a root that covers more than `lifecycle.MaxRootSpan` sequence numbers (22.1). |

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
from, and to a commit report with a root wider than the service follows (22.1).

A quarantined log is not only missing from one message. While a chain holds a quarantined log whose first topic is
that of an execution event, the service has read an execution it cannot attribute to a message, and it judges no
message bound for that chain late (25.1).

A quarantined log is decoded again when there is reason to expect a different result: when its row was written by a
different `ccip.DecoderVersion`, or when an operator asked for it. Retrying happens in one place only, at the start
of each run of the chain's engine, before the run reads anything new, and inside transactions the engine opens the
way it opens a write transaction (7.3): `CheckFence`, then the live cursor locked. A retry can therefore not overlap
a rollback of the same block, which locks the same cursor. In each such transaction the engine calls the sink's
`core.LogRetrier.RetryLogs` with the chain's recorded position, and the projector takes up at most `RetentionBatch`
due rows in `(block_number, log_index)` order: it reads each raw log again, projects one that now decodes exactly as
if it had just arrived in a batch (22.4 steps 2 to 8) and deletes its row, and stamps one that still fails with the
current version, clearing the operator's mark. The engine repeats the transaction until the sink reports nothing
due.

A retry transaction that fails is tried again after the pause of 7.3, and its failures count as those of a range's
own work do there. While they do not count (the database is unavailable) the run reads nothing, and the chain becomes
`degraded` once that has lasted `DegradedAfter` (7.7). After `PoisonAttempts` counted failures in a row the run stops
retrying and starts to read: the rows stay quarantined and due, their incident stays open, the failure is logged, and
the next run begins with them again. Giving up is safe here where skipping a range is not, because nothing is lost by
it: the raw logs are stored, and the incident says that they are not decoded.

The operator's command `sentinel decode retry --chain <name>` decodes nothing itself. In one transaction it revokes
the chain's lease (`LeaseManager.Revoke`, as `chain resume` does, 7.7) and then marks every quarantined log of the
chain (`lifecycle.RequestRetry`): the run that holds the lease ends at its next fence check, and the next run tries
the marked logs first.

The quarantine holds canonical logs only: a row goes when its block is reverted (22.4 step 1). The incident resolves
when the chain has no quarantined log left.

`ccip.DecoderVersion` is an untyped integer constant (`const DecoderVersion = 1`) that is raised with every change to
the decoding behaviour of a released version: it tells the rows of the quarantine apart by the decoder that wrote
them, and no row exists that an unreleased decoder wrote. It is 1 in the first release.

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

Discovery runs under the chain's lease every `registry.RefreshInterval`, the first time before the engine starts. All
of its view calls go to one pinned provider and are made at one block, that provider's latest, so that they describe a
single state of the chain.

1. `Router.typeAndVersion()`. The type must be `Router`.
2. `Router.getOffRamps()` gives pairs of source selector and OffRamp. Several OffRamps can serve one source. A pair
   with the zero address names no contract and is skipped.
3. `Router.getOnRamp(selector)` for every candidate destination: the **watched selectors** (the selectors of the other
   configured chains and the chain's configured `remoteSelectors`) and every source selector that step 2 returned,
   since lanes usually exist in both directions. The zero address means that there is no lane.
4. `typeAndVersion()` of every ramp found, parsed as `<Type> <major>.<minor>.<patch>[-suffix]`: the type is what
   precedes the first space and the version what follows it, and a version that holds white space does not parse.
   The type is judged
   for the role in which the Router named the address: `OnRamp` for an address that `getOnRamp` returned, `OffRamp`
   for one in the list of `getOffRamps`. A number is decimal digits without a leading zero, and one that does not
   fit in 64 bits does not parse. The suffix is whatever
   follows the first `-` after the patch number, and is not empty: `1.6.2-beta-1` parses, `01.6.0` and `1.6.0-` do
   not. An address has one row and so one role. One that the Router names in both roles is judged once, in the role
   its own type names, and in the role of step 2 when its type names neither; its naming in the other role is
   logged and otherwise ignored. A Router that does this was configured wrongly, and the service neither stops
   following a ramp for it nor fails the discovery.

   | Type and version | Result |
   |---|---|
   | the role's type, `1.6.x` | supported, family 1.6 (a deployed 1.6 ramp may report `1.6.0` or `1.6.2-dev`) |
   | the role's type, `2.0.x` | supported, family 2.0 |
   | the role's type, or the same with the prefix `EVM2EVM`, in a version below 1.6 | unsupported, reason `older_version` |
   | any other type or version that parses, the other role's type included | unsupported, reason `unknown_version` |
   | a revert, or an answer that does not parse | unsupported, reason `unreadable` |

5. `getStaticConfig()` of every supported ramp. Its first field, the ramp's own chain selector, must equal the selector
   configured for the chain; otherwise the ramp is unsupported (reason `selector_mismatch`), because the configuration
   and the chain disagree about which chain this is. A call that reverts, or an answer that does not decode, makes
   the ramp unsupported with reason `unreadable`. The field `rmnRemote` is kept: it is the contract this ramp asks
   about curses (21.3).
6. `getDynamicConfig()` of every supported OnRamp. Its first field is the FeeQuoter the ramp asks for the fee of a
   send, in both families. `typeAndVersion()` of the FeeQuoter must name one the ramp can call: `FeeQuoter 2.0.x` for
   a 2.0 OnRamp, which calls `quoteGasForExec`, a function the 1.6 FeeQuoter does not have; `FeeQuoter 1.6.x` or
   `FeeQuoter 2.0.x` for a 1.6 OnRamp, whose `getValidatedFee` both have. The address is then kept on the OnRamp's
   row. In every other case it is left empty and the FeeQuoter's answer in 21.3 is unknown.
7. `Router.getArmProxy()`: the contract the Router itself asks about a global curse. It is kept on the Router's row;
   a call that reverts, or an answer that does not decode, leaves it empty.

In steps 5 to 7 only an answer of the contract decides: a revert, or data that does not decode. A call that could not
be made (no provider, a timeout, a block the provider no longer serves) fails the discovery as a whole, as in the
steps before, and nothing is stored from it: a partial discovery would overwrite what is known with nothing.

The result is stored in `contracts` (one row per address: role, family, the reported type and version, and what steps
5 to 7 kept) and `lane_contracts` (one row per chain, role, remote selector and address). A pair the Router no longer
returns is marked inactive and kept.

An unsupported contract is recorded with its reason and is not indexed. A ramp of CCIP 1.5 or earlier
(`older_version`) is the expected case, and nothing more happens: it carries messages of another format, which the
service does not follow, and it cannot execute a message the service does follow. In 1.5 every lane has an OnRamp and
an OffRamp of its own, and the OffRamp accepts a message only if its id equals a hash that includes that OnRamp's
address (`docs/research/chainlink-ccip.md`, claims 11 and 32; claim 32 was read from the 1.5 release at its tag, which
is not among the checkouts the research pins, and the 1.5 bindings that are pinned show only that an OffRamp's static
configuration names one OnRamp). Any other reason opens the incident
`unsupported_contract`, which resolves when a later discovery no longer finds the contract, or finds it supported.
An OffRamp of a kind the
service does not know may well execute messages it follows, where it cannot see them: while the Router names one, the
messages of its lanes are not judged late (25.1).

**Confirmation.** The newest block can still be replaced, and with it what the Router said there. A contract that the
Router named only on a block that was later abandoned is not a CCIP contract, and its logs must never be read as CCIP
events. A pair is therefore recorded **unconfirmed**, with the number and hash of the block of the read that found it,
and its ramp is not followed yet. A pair becomes confirmed, for good, in one of two ways:

- the Router names it at a final block. Right after a discovery that left a pair unconfirmed, and then every
  `registry.StatusInterval`, the registry asks `core.ChainView` what the chain's final block is (6.3; it does not
  depend on an engine having run) and repeats steps 2 and 3 at that block for the selectors of the unconfirmed pairs,
  and steps 4 to 6 for the ramps of the pairs it finds there. What those calls answer at the final block replaces
  what the discovery kept, so that a ramp is classified, and its static configuration and FeeQuoter are taken, from
  a block that cannot be replaced. A provider that no longer has the state of that block cannot answer, and that is
  not an error: the second way remains;
- the block of the read that found it has become final: it is at or below the chain's final block and the header the
  provider serves at that height has the recorded hash. Every call of that discovery was made at that block, so what
  it kept about the ramp is confirmed with the pair.

When that header has another hash, the read was made on a block that was replaced. If the newest discovery names the
pair, the pair stays unconfirmed with the block of that discovery. If it does not, the Router named the pair on an
abandoned fork only, and the row is deleted. Nothing was ever read from its ramp, so there is nothing to undo.

The price is that a ramp is followed late: where the provider serves the state of the final block, within
`StatusInterval` of the moment the block that named it became final, and otherwise one finality delay after the
discovery that found it. The same holds for a first start, when nothing is confirmed yet: the chain's engine starts
once the first ramp is confirmed, which takes seconds with a provider that serves the state of the final block and
one finality delay with one that does not. The blocks that pass meanwhile are read when the filter gains the ramp
(7.5), and 25.1 does not judge a message late while an OffRamp of its destination is known and not followed.

**The list of OffRamps.** An execution on an OffRamp the service has not heard of is in no log it asks for. How far
the service has seen a chain therefore depends on when it last read the Router's list (25.1). Every `StatusInterval`,
at the block of the status check (21.3), the registry repeats step 2. If the answer names a pair that is not on
record, it runs a discovery at once. Whenever a read of the list ends with every pair it named on record, whether
they were there already or the discovery has just stored them, the registry records on the Router's row the block of
the read, that block's time, and its own clock as it stood before the read began (`ramps_read_block_number`,
`ramps_read_block_time`, `ramps_read_at`).

The read was made at the newest block, which can be replaced. The record is therefore **void** from the moment a
reorganisation of the chain is recorded after it whose common ancestor lies below the block of the read: a row of
`reorgs` with `detected_at >= ramps_read_at` and `ancestor_number < ramps_read_block_number`. The list may have been
read on the blocks that were replaced, and may differ on the ones that replaced them. A void record counts as no
record (25.1) until the registry's next read, at most `StatusInterval` later.

Two things remain, and both are stated as limitations, not handled. An OffRamp that the Router named and removed
again between two reads is never seen. And a provider that still serves the abandoned blocks after the service has
recorded the reorganisation can answer a read from them; that record stands until the next read, and it matters only
if the Router's list differs between the two forks.

An operator can add ramps by hand (`extraContracts`, each with its role and family) for a ramp the Router no longer
names. They are treated as discovered and confirmed, except that steps 4 and 5 only warn.

### 21.2 The filter

A chain's log filter is the addresses of all supported ramps with a confirmed pair, active or not, with the five
topics of 20.1. Discovery never removes an address: an execution can still arrive on an OffRamp after the Router
stopped naming it. Nor does it take back a classification. Once a pair of a supported ramp is confirmed, the ramp
stays supported, with the family and the static configuration it was confirmed with, whatever it answers later; a
later answer that would classify it otherwise is logged. What a later discovery does refresh on such a ramp is what
can change by design, its dynamic configuration (step 6 of 21.1, and 21.3). Only a supported classification is kept
in this way. A contract that was found unsupported is judged again at every discovery, confirmed pair or not, and
its row follows the answer: when it is found supported the row says so, the ramp joins the filter once a pair of
it is confirmed, and its incident resolves (21.1) because the stored row changed, not because one read said so.

When the set changes, the chain's engine run ends and the next one starts with the new filter (7.5), which back-fills
the history of the new addresses. While the set is empty the chain has no engine: its status stays `unknown`, with
the reason. No engine is there to record it, so the registry does, through `core.BlockWindowWriter.SetStatus` and
under the fence: the Router could not be validated, no supported ramp was found, or the first pair is not confirmed
yet. Every failed discovery and every failed read of lane status is logged with its error kind.

The history of a new address is read from the first block of the live stream, which can lie before the block in
which the Router first named the ramp. What the address emitted then is read as what it emits now: the service takes
the Router's word for the contract, not for a period. For a ramp that is right. A ramp accepts sends from whichever
router its own configuration names (21.3), which need not be the one the service was given, and what it carried
before the Router named it are messages like any other. It is wrong for an address that was something else before,
such as a proxy whose implementation was replaced: earlier logs of it that carry one of the five signatures and
decode are stored as CCIP events. The service has no means to tell, and this is a stated limitation. A message
stored that way is not judged late unless it was sent after the destination's coverage began (25.1).

If the Router cannot be validated (step 1), the chain does not start either: its status stays `unknown` with the
reason, and discovery is tried again every `registry.RefreshInterval`: the provider pool has already retried each
call with backoff (5.2), so the registry adds none of its own, and a failed read of lane status is likewise tried
again at the next `registry.StatusInterval`. If a later discovery fails, the stored set stays in use, and the
record of the last read of the list (21.1) grows old with it.

### 21.3 Lane status

Several contracts can stop a lane, and the service reads each of them. Every `registry.StatusInterval`, at the pinned
provider's latest block, for each active, confirmed pair whose remote selector is watched (21.1 step 3):

| Gate | Side | Read | Column |
|---|---|---|---|
| The ramp's configuration | OnRamp, remote = destination `D` | `getDestChainConfig(D)`: the `router` field is not the zero address (1.6: the third of three values; 2.0: the first field of the struct) | `enabled` |
| | OffRamp, remote = source `S` | `getSourceChainConfig(S)`: `isEnabled` is true, and for 2.0 the `onRamps` list is not empty | `enabled` |
| The FeeQuoter's configuration | OnRamp | `getDestChainConfig(D)` at the ramp's FeeQuoter (21.1 step 6): the first field, `isEnabled`. The OnRamp calls the FeeQuoter while it prices every send (`getValidatedFee` in 1.6, `quoteGasForExec` in 2.0), and the FeeQuoter reverts for a destination it has not enabled. | `fee_quoter_enabled` |
| A curse on the remote chain | both | `isCursed(bytes16(uint128(remote)))` at the ramp's `rmnRemote` | `cursed` |
| A global curse, as the ramp sees it | both | `isCursed()` at the ramp's `rmnRemote`, once per distinct contract | `globally_cursed` |
| A global curse, as the Router sees it | both | `isCursed()` at the contract `Router.getArmProxy()` returned (21.1 step 7). The Router checks it in `ccipSend` and in `routeMessage`, and only the global curse. | `router_cursed` |

Pairs with other chains are listed without a status: reading it for every lane of a large chain would cost hundreds
of calls a minute, which public endpoints do not grant. For 1.6 OffRamps the registry also reads `getDynamicConfig()`
and keeps `permissionLessExecutionThresholdSeconds` (25.1).

The answers are stored on the `lane_contracts` row with the block they were read at. They are **inferred** facts in
the sense of section 1: read from the chain, but true only as of that block. An answer that could not be obtained
(the call reverted, the contract is of a kind that does not have the function, the FeeQuoter or the Router's contract
is not known, no provider) is stored as unknown, with the reason, and is never read as "enabled" or "not cursed". An
answer must also look like one: the return data of a FeeQuoter's `getDestChainConfig` is taken only when it consists
of whole 32-byte words and its first word is 0 or 1.

Rule `lane-status/v1` turns the answers of one side into two statements, and the API reports the rule with every
answer it used:

- **disabled** when a configuration gate of the side answered that it is; **enabled** when every configuration gate of
  the side answered and none said so; otherwise unknown;
- **cursed** when a curse gate of the side answered that it is; **not cursed** when all three answered and none said
  so; otherwise unknown.

A gate that blocks decides, whatever the others say or fail to say; a missing answer only ever turns "enabled" or
"not cursed" into "unknown".

The ramp's own RMN contract and the Router's are read separately because each decides for a different contract
whether a call reverts, and nothing forces them to be the same proxy (`docs/research/contract-views.md` 4.4).
`isCursed(bytes16)` is true for every subject under a global curse, which is why the global answer is read on its
own.

What a curse looks like otherwise depends on the version. A cursed 2.0 lane shows nothing in ramp logs: sends and
executions revert. A cursed 1.6 lane shows reverted commits and executions that succeed while skipping the cursed
source. In both cases messages simply stop moving, which is why the status is read from the contracts.

### 21.4 Lanes

A lane is a pair of selectors, written `<source>-<destination>` in decimal. The API's list of lanes is the union of the
pairs in `lane_contracts` and the rows of `lanes`, which holds every pair an event was stored for (22.4). A lane's
version is that of its ramps, and of its messages when no ramp is known. A lane can have an OnRamp side, an OffRamp
side or both, according to which of its chains are indexed, and a side can have several ramps: several OffRamps can
serve one source, and a ramp the Router no longer names stays listed. The API lists each ramp of a side with whether
the Router names it now and whether it is confirmed (21.1).

## 22. Message projection

`internal/lifecycle` implements `core.LogSink`. It turns the events of section 20 into two kinds of rows: **event
rows**, which record what was seen on a chain, and one **summary row** per message, which is computed from them. Its
entry points:

```go
// Project is core.LogSink: everything one ingestion transaction changes for one chain (22.4).
func (p *Projector) Project(ctx context.Context, tx pgx.Tx, change core.Change) error

// RetryLogs is core.LogRetrier: quarantined logs that are due to be decoded again (20.7).
func (p *Projector) RetryLogs(ctx context.Context, tx pgx.Tx, retry core.LogRetry) (more bool, err error)

// PruneOrphaned deletes event rows that stopped being canonical before cutoff (22.6); now is the
// time it gives to a summary that changes. Its method value is a core.PruneFunc.
func (p *Projector) PruneOrphaned(ctx context.Context, tx pgx.Tx, now, cutoff time.Time, limit int) (deleted int, err error)

// RequestRetry marks every quarantined log of a chain to be decoded again (20.7).
func RequestRetry(ctx context.Context, tx pgx.Tx, chain core.ChainID) (marked int, err error)

// Fold computes the summary of one message from its rows (22.2). ok is false when rows holds
// neither a send nor an execution: such a message has no summary.
func Fold(rows Rows) (summary Summary, ok bool)

// Rows is every send and execution row of one message, canonical or not, and the canonical
// commit roots that cover it. Summary is one row of the messages table, without its two
// bookkeeping times.
type Rows struct {
	Sends      []SendRow
	Executions []ExecutionRow
	Roots      []RootRow
}
```

### 22.1 Event rows

Tables `message_sends`, `message_executions` and `commit_roots` hold one row per decoded log; `commit_roots` holds one
per Merkle root, because one log carries several. The primary key is the identity of the raw log, `(chain_id,
block_hash, log_index)`, plus the index of the root within its log. A row therefore exists once per fork on which the
event was seen, and storing the same log twice changes nothing. The rows of a chain are written only by transactions of
that chain's engine, and by the retention job.

Besides the decoded fields (section 20) every event row has:

- `canonical` and `orphaned_at`, with the meaning they have on `raw_logs`;
- `final`: the block is at or below the chain's recorded finalized block (22.3);
- on sends only, `ready`: the finality the message asked for has been reached (22.3). The row keeps which condition
  was met (`ready_by`: `finalized`, `safe` or `depth`), the recorded block that met it (`ready_block_number`), when
  the service recorded it, on the chain's clock and on its own (`ready_head_time`, `ready_observed_at`), and whether
  it saw the send become ready (`ready_witnessed`). A send that is final is ready, and the table refuses a row that
  says otherwise;
- `observed_at` and `observed_source`: the time of the transaction that first stored the row, and whether it came from
  the live stream, a backfill or a repair;
- the selector of the chain it was emitted on (`source_selector` on sends, `dest_selector` on executions and roots),
  taken from the chain's configuration, so that rows of different chains can be matched without a join.

Two decoded events are quarantined like a log that does not decode (20.7).

- A send whose `source_selector` field does not equal the selector configured for the chain it was read from: either
  the configuration or the contract is not what it claims to be (reason `chain_selector`).
- A commit report with a root that covers more than `lifecycle.MaxRootSpan` sequence numbers (reason `root_span`),
  as a whole. Storing a root folds the summary of every known message it covers (22.5), so a root of unlimited width
  would be a transaction of unlimited size. CCIP's commit process limits a root to its configured tree size
  (`MaxMerkleTreeSize`, `commit/plugin.go` of `chainlink-ccip` at the commit in `docs/research/SOURCES.md`), but the
  value in force on a lane cannot be read from the chain. The service therefore has a limit of its own, well above
  any tree the proof format is built for, and reports what exceeds it instead of dropping it silently.

### 22.2 The summary row

Table `messages` has one row per message id. It is what the API lists, filters and sorts, and every column of it,
apart from the two times that say when the row was created and last written, is a function of the message's event rows
and of nothing else: `lifecycle.Fold` is a pure function from the event rows of one message to its summary. It reads
no clock, no configuration and no database. That is the property the rest of this section relies on, and the one the
tests attack: for any set of event rows, any order of arrival, any split into transactions and any number of
repetitions produce the same summary.

`Fold` takes every send and execution row of the message, canonical or not, and the canonical commit roots that
cover it (22.5). It is exported with plain Go inputs and outputs so that it can be tested, and fuzzed, without a
database. Wherever it speaks of the first or the last row it means the order `(chain_id, block_number, log_index,
block_hash)`, with `root_index` last for commit roots. That order is total, so the result cannot depend on the order
in which the rows were read.

1. No send and no execution row: there is no summary (the row is deleted).
2. None of them canonical: state `orphaned`, and `reorged` is true. So that what was seen on the abandoned fork can
   still be shown, the other fields are computed by rule 3 from the rows that were orphaned last, as if they were
   canonical: the sends that share the greatest `orphaned_at` among the sends, and the executions that share the
   greatest `orphaned_at` among the executions. There is no commit root, and no fact of 22.3: an orphaned row has
   none.
3. Otherwise the canonical rows decide:
   - **The send.** The canonical send, if there is one. Should there be more than one (which the protocol rules out,
     because the message id commits to the source chain, the OnRamp and the sequence number), the first is used and
     the summary carries the anomaly `duplicate_send`.
   - **Lane and version.** Those of the send. Without a send, those of the first canonical execution: its source
     selector, the selector of the chain it was seen on, and its version.
   - **Executions.** A canonical execution **counts** when it agrees with the lane and the version: its source
     selector is the lane's, the chain it was seen on is the lane's destination, and its version is the summary's. A
     row that disagrees on a selector does not count and adds the anomaly `selector_mismatch`; one that agrees on
     both selectors and not on the version does not count and adds `version_mismatch`. A genuine OffRamp produces
     neither, because the message id commits to both selectors and to the contracts of one family. The counted
     executions are the attempts, in order. The **deciding execution** is the first success, or else the last
     failure. More than one success adds the anomaly `multiple_success`.
   - **The commit root** (1.6). The first canonical root covering the message.
   - **The state**, by the precedence in section 23.
   - `reorged` is true when the message has at least one row that is not canonical.

The anomalies are the constants of `core.Anomaly`, listed in the order of `core.Anomalies`. None of them changes the
state.

The summary stores, for each of the send, the root and the deciding execution: the chain, the block number and hash,
the log index, the transaction hash and the block time. It stores the facts of 22.3 copied from those rows (whether
each of the three is final; whether the send is ready, the two times at which that was recorded and whether it was
witnessed), the number of attempts and of failed attempts, the times of the first and the last attempt, and
`ordering_time`: the block time of the send, or of the first attempt when the send was not observed. Lists are ordered
by `(ordering_time, message_id)`.

Latencies are not stored. They are differences between stored times and are computed where they are shown (28.3
and 28.4).

### 22.3 Facts that depend on how far a chain has come

Two facts about an event are not carried by any log. They follow from the position of the chain, which the engine
reports in `Change.Advance` and, for the logs of a batch, in the batch itself (the recorded finalized height and the
block time of the recorded head).

**Final.** An event is final when its block number is at or below the finalized block recorded for its chain under
the chain's finality policy (6.1, section 24).

**Ready.** A send is ready when the source-side condition its message asked for holds at a recorded position. This is
the earliest moment at which CCIP's default verifier, the Committee Verifier, may attest to the message; in 1.6 it is
the earliest moment at which the commit process may include it.

| Requested finality (20.3) | Ready when |
|---|---|
| Finalized (the default, and every 1.6 message) | the send is final |
| Safe | the recorded safe block is at or above the send's block, or the send is final. Where no safe block is recorded, because no provider of the chain serves the tag: the send is final. |
| A depth of `N` blocks | the recorded head is at least `N` blocks above the send's block (`head - block >= N`), or the send is final |
| Safe or a depth, when a send with the same sequence number on the lane was reorganised away | the send is final |

`ready_by` names the condition that was met: the one the message asked for when it holds, `finalized` otherwise.

The last row is the verifier's own rule after a reorganisation, applied to the reorganisations the service recorded:
it holds for a send while `message_sends` has a row of the same chain, the same destination and the same sequence
number that is not canonical. Such a row is what a reorganisation leaves behind when it moves a send to another
block, or replaces it by another message with its number.

These are the conditions the Committee Verifier applies (`docs/research/message-semantics.md` section 3). Two things
are not modelled, or not fully, and both can only make CCIP later than the service expects, never earlier:

- after a reorganisation the verifier waits for full finality for every sequence number whose send it saw move to
  another block or disappear, whatever the message asked for. The service applies the rule to the reorganisations it
  recorded itself, and the two need not have seen the same ones. Where the verifier saw one that the service did not,
  a message that asked for less than finality can be reported ready earlier than CCIP treats it so, by at most the
  chain's finality delay. In the opposite case the message is simply executed before the service calls it ready,
  which costs nothing;
- a 2.0 message can require further verifiers, and each decides for itself when it attests. Their rules are not
  public state. A message that needs one can be ready here and still be waiting there, and the service cannot tell.

**A fact is the record of an observation.** `final` and `ready` say that the condition held at a position the service
recorded. A fact is recorded once and stands for as long as its row is canonical. A later position does not withdraw
it: not when the head falls back below the depth that was asked for, not when the safe block moves back, and not when
an operator rewinds the chain (7.7). That is what the fact stands for. A verifier that saw the condition hold has
attested, and nothing in CCIP withdraws an attestation because the source chain's head moved afterwards
(`docs/research/message-semantics.md` section 3). The message itself is another matter: when the send's own block is
reverted, the row stops being canonical and its facts go with it, and a row that becomes canonical again starts
without them, as a new row would.

**When.** Readiness is recorded together with the moment the service recorded it, and the moment is kept on two
clocks, because 25.1 needs both.

- `ready_head_time` is the block time of the source chain's recorded head at that moment (`ChainAdvance.HeadTime`, or
  `LogBatch.HeadTime` when the fact comes from a batch alone). It is the chain's own clock, and no fault of the
  service's clock touches it. It is not always late: on a chain whose head stands still while its finalized block
  advances it lies before the moment the condition began to hold.
- `ready_observed_at` is the service's clock in the transaction that recorded the fact (`Change.At`). It is never
  earlier than the moment the condition began to hold, as far as the service's clock is right.

**Witnessed.** `ready_witnessed` says that the service saw the send become ready. All of these hold:

- the fact was recorded from a position (`Change.Advance`);
- a position was recorded before it, at most `lifecycle.MaxObservationGap` earlier (`PreviousObservedAt`);
- the condition did not hold at that earlier position, judged by its blocks (`PreviousHead`, `PreviousSafe`,
  `PreviousFinalized`) exactly as the table above judges the current ones. A send in a block above the earlier head
  was not ready then, whenever its row was stored. Where the earlier position lacks a block the judgement needs (no
  finalized block, or no safe block for a message that asked for `safe`), the condition is not known not to have
  held.

The moment then lies between the two positions. In every other case the fact is recorded unwitnessed: it comes from a
batch alone (a backfill, a repair, a retried log); there is no earlier position or it is too old (a first start, a
restart after downtime, the first position after a rewind); or the condition already held at the earlier position and
the row was only recorded now (a row that arrived late, or one left over by 22.4 step 3).

Witnessed is a statement about positions, not about processes: two consecutive recorded positions at most
`MaxObservationGap` apart bracket the moment, whether or not a process was running between them. A restart shorter
than the gap therefore changes nothing, and the error a witnessed time can hide is bounded by the gap plus whatever
delay the provider has in advancing its own `finalized` and `safe` tags. An unwitnessed time says only "not later
than this": the send may have been ready long before. Only witnessed sends contribute samples of source finality
latency (28.4), and wherever the API shows the time of an unwitnessed one it says so.

`source_finalized` is an **inferred** state: no CCIP contract announces it. Rule `source-ready/v1`, with these inputs,
is what the API reports for it: the send's block, the requested finality, the condition that was met and the recorded
block that met it, the finality policy of the chain, the two times, and whether the moment was witnessed.

### 22.4 Project

`Project` is called once per transaction (7.3) and does the following, in this order.

1. **Revert.** For the blocks in `Change.Reverted`: event rows of those block hashes that are canonical are marked
   `canonical = FALSE` with `orphaned_at = Change.At`, and their facts are cleared. Quarantine rows of those blocks
   (20.7) are deleted.
2. **Apply.** Each log of the batch is decoded by its first topic (20.1). A log that does not decode, and a decoded
   event that 22.1 refuses, is quarantined (20.7) and the rest of the batch goes on. Each decoded event is inserted; a
   row that exists and is canonical is left exactly as it is; a row that exists and is not canonical becomes canonical
   again and starts afresh. When the change carries no position, the batch's own is used (`FinalizedKnown`): every
   canonical row of the batch's logs that is not final and lies at or below `FinalizedNumber` becomes final, and a
   send among them that is not ready becomes ready by finality, unwitnessed, with `LogBatch.HeadTime` and `Change.At`
   as its two times. When the change carries a position, step 3 does all of it.
3. **Advance.** With the position in `Change.Advance`: canonical rows of the chain that are not final and lie at or
   below the finalized block become final; canonical sends that are not ready and satisfy 22.3 become ready, with the
   times and the witnessed mark of 22.3. Rows inserted in step 2 are among them. At most `lifecycle.AdvanceBatch`
   rows of each table are taken, oldest first by `(block_number, log_index)`; the rest are taken at the positions that
   follow (the engine records one at every poll, 7.3), where they are unwitnessed by the rule of 22.3, because their
   condition already held at the position before.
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

The work of one call is bounded by its inputs: a batch holds at most `MaxLogsPerBatch` logs unless it is a single
block (7.2), a commit root covers at most `MaxRootSpan` messages, and a position takes at most `AdvanceBatch` rows of
each table.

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
logs they came from (9.4). `PruneOrphaned` selects at most `limit` such rows in `(chain_id, block_number, log_index)`
order with `FOR UPDATE SKIP LOCKED`, deletes them, and runs steps 6 and 7 for their messages, so a summary whose last
row disappears is deleted with it and one that keeps canonical rows loses its `reorged` mark. A summary that changes
this way gets the `now` of the call as its `updated_at`, and step 8 announces the lanes whose summaries changed or
disappeared. Deleting rows that are
not canonical cannot change which root covers which message, so it needs no lane lock. Quarantined logs (20.7) go when
their raw log goes.

## 23. The message state machine

A message's state is not a record of transitions. It is computed by `Fold` (22.2) from the evidence that is canonical
at the moment, so it can move backwards when a reorganisation takes evidence away, and it never depends on the order in
which the evidence arrived.

### 23.1 States

| State | Means | Evidence | Provenance | Versions |
|---|---|---|---|---|
| `sent` | The source OnRamp accepted the message. | A canonical `CCIPMessageSent`. | observed | 1.6, 2.0 |
| `source_finalized` | The source-side condition the message asked for has been reached: the earliest moment at which CCIP's default verifier (in 1.6, its commit process) may act on the message. | The send is ready (22.3). | inferred, rule `source-ready/v1` | 1.6, 2.0 |
| `committed` | The destination OffRamp accepted a commit report whose range covers the message's sequence number. | A canonical commit root covering the message (22.5). | observed | 1.6 |
| `failed` | The destination OffRamp recorded a failed execution, and no successful one has been seen. | A counted canonical `ExecutionStateChanged` with state 3 (failure), and none with state 2. | observed | 1.6, 2.0 |
| `executed` | Execution succeeded on the destination. | A counted canonical `ExecutionStateChanged` with state 2 (success). | observed | 1.6, 2.0 |
| `orphaned` | Every event of the message was seen only on blocks that are no longer canonical. | Event rows, none of them canonical. | observed | 1.6, 2.0 |

The state is the highest that has evidence, in this order: `executed`, `failed`, `committed`, `source_finalized`,
`sent`. `orphaned` applies only when no row is canonical.

Five things about the table are deliberate.

- **`source_finalized` is about the default verifier.** The conditions of 22.3 are those of the Committee Verifier.
  A 2.0 message can require further verifiers, each of which decides for itself when it attests, by rules that are not
  public state. The state therefore says "the default verifier may act", not "CCIP may execute".
- **`committed` claims exactly what was seen.** The report proves that a root over the range was accepted. That the
  message is a leaf of that root follows from how CCIP builds reports, and the service does not verify it: it has no
  Merkle proof before execution.
- **`failed` claims exactly what was recorded.** In 1.6 only the DON's execution or, after the waiting period, a
  manual one reaches the OffRamp, both with a proof against a committed root, so a recorded failure is a failed
  attempt to execute a message that was committed. It need not be the message's fault: a manual caller supplies the
  attempt's off-chain token data, which the root does not commit to, and wrong data fails the attempt as well. In 2.0
  `execute` is open to anyone, and the contract's own comments say that the
  recorded state `FAILURE` "cannot be relied upon to mean that the message execution failed due to an error in the
  message processing": a call with wrong verifier data is recorded as a failure too (`OffRamp.sol` at the 2.0 commit
  of `docs/research/SOURCES.md`, the comments on `getExecutionState` and `execute`). The state says that the OffRamp
  recorded a failure and no success has been seen since. It does not say that the message, its receiver or its
  verifiers are at fault, and no text of the API or of an alert may say so. 25.3 counts such failures accordingly.
- **There is no `verified` state.** In 2.0 verification happens off-chain. The default Committee Verifier and the
  other verifiers the documentation describes leave nothing on either chain before execution (section 19), and the
  service consumes no signal that is specific to one verifier. Between `source_finalized` and `executed` it knows only
  that no execution has been seen.
- **Lateness is not a state.** Whether a message is late is a judgement against thresholds an operator chose; it is
  reported as flags (25.1), beside the state, never instead of it.

`source_finalized` is the one inferred state. Wherever the API reports it, it reports the rule and its inputs (22.3):
the send's block, the finality the message asked for, the condition that was met and the recorded block that met it,
the chain's finality policy with its source (section 24), the two times at which the service recorded it, and whether
it saw it happen.

### 23.2 Transitions

| From | To | When |
|---|---|---|
| none | `sent` | A send is stored. |
| none | `executed`, `failed` | An execution is stored for a message whose send was never seen: the source chain is not indexed, or the send lies before the first indexed block. |
| `sent` | `source_finalized` | The send is recorded ready (22.3). |
| `sent`, `source_finalized` | `committed` | A root covering the message is stored (1.6). |
| `sent`, `source_finalized`, `committed` | `failed` | A failed attempt is stored. |
| any but `executed` | `executed` | A successful execution is stored. From `failed` this is a retry: by hand in 1.6, where the DON does not execute a message that was attempted before, and by anyone in 2.0. |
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
- source finality: reached, with the rule, its inputs, the two times at which the service recorded it and whether it
  saw it happen (22.3); or pending;
- for 1.6, the commit;
- for 2.0, one entry `verification` with status `not_observable`, so that the gap is visible and explained;
- every execution attempt in order, failed ones included, with the return data and, when known, the details of 27;
  an execution that did not count (22.2) is listed with the anomaly that excluded it;
- rows that are no longer canonical, marked as such.

Every entry carries its provenance. An entry that is an event row also carries the reference to its evidence (chain,
block number and hash, transaction, log index), whether the row is canonical and whether its block is final. The two
entries that are not event rows, source finality and verification, have neither mark: nothing was stored for them
that a reorganisation could take back by itself (22.3 says what happens to a recorded readiness).

### 23.5 Properties

These hold for every sequence of ingestion transactions, and the tests of `internal/lifecycle` generate sequences to
check them:

1. The summary of a message equals `Fold` of its event rows. In particular it does not depend on the order in which
   the rows were stored or read, on how they were split into transactions, or on how often a log was delivered.
2. A message with a counted canonical successful execution is `executed`, whatever else is stored.
3. Reverting blocks and applying the same blocks again gives the summary it had before, except for the facts of 22.3,
   which are recorded afresh with new times.
4. No committed summary lacks a state, and no summary exists for a message without event rows.
5. A fact of 22.3, once recorded, stays for as long as its row is canonical, whatever positions follow.

## 24. Finality per chain

Section 6.1 defines the two policies. This section says which one each chain gets, and why.

The policy answers one question: from which moment may CCIP's off-chain components treat a source block as final? The
best public evidence is how Chainlink's own node software is configured for each chain, because CCIP 1.6 reads source
chains through it (`docs/research/chainlink-node.md` section 3), and what the CCIP documentation says about each chain
(`docs/research/official-docs.md` section 5). For the seven mainnets the two agree. The documentation's table does not
cover testnets: their policies come from the node's configuration alone. The policy of a local development chain is
synthetic and says nothing about any network.

| Chain | Preset | Chain id | Selector | Policy | Evidence |
|---|---|---|---|---|---|
| Ethereum | `ethereum-mainnet` | 1 | 5009297550715157269 | `tag` | node: `FinalityTagEnabled = true`; docs: "Finality tag" |
| Arbitrum One | `arbitrum-mainnet` | 42161 | 4949039107694359620 | `tag` | the same |
| Base | `base-mainnet` | 8453 | 15971525489660198786 | `tag` | the same |
| OP Mainnet | `optimism-mainnet` | 10 | 3734403246176062136 | `tag` | the same |
| Polygon PoS | `polygon-mainnet` | 137 | 4051577828743386545 | `depth`, 500 blocks | node: `FinalityTagEnabled = false`, `FinalityDepth = 500`, with the comment that the tag has been violated on this chain; docs: "Block depth (500 blocks)" |
| Avalanche C-Chain | `avalanche-mainnet` | 43114 | 6433500567565415381 | `tag`, offset 2 | node: tag enabled, `FinalizedBlockOffset = 2`; docs: "Finality tag" |
| BNB Smart Chain | `bsc-mainnet` | 56 | 11344663589394136015 | `tag`, offset 2 | the same |
| Ethereum Sepolia | `ethereum-sepolia` | 11155111 | 16015286601757825753 | `tag` | node configuration for the testnet |
| Arbitrum Sepolia | `arbitrum-sepolia` | 421614 | 3478487238524512106 | `tag` | the same |
| Base Sepolia | `base-sepolia` | 84532 | 10344971235874465080 | `tag` | the same |
| OP Sepolia | `optimism-sepolia` | 11155420 | 5224473277236331295 | `tag` | the same |
| Avalanche Fuji | `avalanche-fuji` | 43113 | 14767482510784806043 | `tag`, offset 2 | the same |
| Local development chain | none | configured | configured | `tag` | none: the development node derives both tags from the head |

**The safe tag.** Every preset asks for the `safe` block (`SafeTag = true`), as the node's configuration does in
effect: its fallback sets `SafeTagSupported = true`, and no chain file that was read overrides it. Whether the tag is
served is a property of
the provider, not of the policy. A provider that refuses it costs nothing: the observation simply has no safe block
(6.3), and a message that asks for `safe` is then judged by finality (22.3). Polygon's public endpoints refused the
tag when they were measured on 2026-12-11 (`docs/research/official-docs.md` section 7). No message asks for `safe`
today: the documentation calls the flag reserved for future use.

Polygon is the case that shows why the policy is configured and not read from the chain. Its nodes serve a `finalized`
tag, one public endpoint reported it one block behind the head, and CCIP does not trust it. The service follows CCIP,
not the node.

**What is not known.** In CCIP 2.0 the source chain is read by the verifiers of each message, which are separate
software. The Committee Verifier's source resolves each chain's defaults from that same node configuration: the CCIP
fallback, then the node's file for the chain, then CCIP's file for it (`chainlink-ccv`,
`integration/pkg/accessors/evmconfig/chaindefaults/README.md`, at the commit in `docs/research/SOURCES.md`). The
policies above are therefore also its defaults. Which version runs in production, what it overrides at run time, and
how any other verifier is configured are not public. The service assumes the defaults. The counter of 23.2 is the
check on that assumption.

**Timing defaults.** These are operator settings with defaults per chain, not protocol constants. `ExpectedFinality`
is the larger of the time the CCIP documentation gives and the gap between head and final block measured through
public endpoints on 2026-12-11, rounded up (`docs/research/official-docs.md` sections 5 and 7); for the testnets,
which the documentation does not cover, it is the measurement alone. It is used for `FinalityStallAfter` and shown
by the API; no judgement about a message rests on it (25.1).

| Chain | Block interval seen | `PollInterval` | `LiveLagBlocks` | `HeadStallAfter` | `ExpectedFinality` |
|---|---|---|---|---|---|
| Ethereum | 12 s | 6s | 5 | 3m | 16m |
| Arbitrum One | 0.25 s | 2s | 240 | off | 19m |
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

`LiveLagBlocks` is about one minute of blocks. `HeadStallAfter` is off for both Arbitrum chains: they produce a block
only when there is a transaction, and the node's own configuration switches its equivalent check off for both
(`NoNewHeadsThreshold = '0'`). A quiet period is not a stall there. `FinalityStallAfter` (25.3) defaults to three
times `ExpectedFinality` and at least ten minutes.

These rows are built in as **presets** (section 29), under the names in the first table, which are this project's own,
together with each chain's Router address from the CCIP directory. A preset is a starting point: every field can be
overridden, and a chain that has no preset is configured in full.

## 25. Detection

Section 22 records facts. This section draws conclusions from them: that a message is late, that a lane is failing,
that a chain has stopped finalising. Every conclusion here is **inferred**, carries the rule that produced it and the
facts it used, and can be reproduced from the stored rows.

One principle governs the section: **the service says "late" only where it has looked.** That it has not seen an
execution is evidence of lateness only where it would have seen one. Where it cannot tell, it says so, and "cannot
tell" is never shown or alerted as "on time", nor as "late".

### 25.1 What "late" means

**The clock starts when the message is ready** (22.3). A message cannot be late before CCIP may act on it.

- `base` is the time at which the service recorded the message ready, on the source chain's clock
  (`source_ready_head_time`). An estimate of that moment is never used: an estimate can lie before the moment itself,
  and a judgement that starts too early is a false alarm. When the service did not witness the moment (22.3), the base
  is an upper bound: the message may have been waiting for longer than the assessment says, never for less. The API
  says which of the two it is.
- `execution due = base + DelayedAfter`, `stalled at = base + StalledAfter`. Both periods are set per lane in the
  configuration, with defaults of 15 minutes and 2 hours. They are operator thresholds, not protocol constants: CCIP
  promises no execution time.

**How far the service has seen the destination.** Lateness is a statement about the destination chain: the message
was not executed there. The service can make it only as far as it has read that chain. `core.DestinationFacts` lists
what decides that, and `DestinationFacts.View` turns the facts into a `core.DestinationView`. The API and the alert
evaluator each load the facts with a query of their own (section 3), and both leave the judgement to that one
function.

| Fact | Read from |
|---|---|
| `Indexed` | the chain has a row in `chains` with `enabled` true (section 29) |
| `Status` | `chain_state.status` |
| the recorded head: `HeadKnown`, `HeadNumber`, `HeadTime`, `HeadObservedAt` | `chain_state.head_number`, `head_time`, `head_observed_at` |
| the live stream: `LiveKnown`, `LiveNextBlock`, `LiveFromBlock`, `LiveFromTime` | the chain's live cursor: `next_block`, `from_block`, `from_block_time` |
| `Unfinished` | the chain's backfill cursors that are not `complete`: `to_block`, `created_head_time` |
| `RampsReadTime`, `RampsReadAt` | the Router's row in `contracts`: `ramps_read_block_time`, `ramps_read_at`; both absent while the record is void (21.1) |
| `UnfollowedOffRamp` | a row of `lane_contracts` with role `offramp` for the lane's source selector whose contract is supported and whose address is not among the `addresses` of the live cursor's `filter` (7.5) |
| `UnreadableOffRamp` | an active row of `lane_contracts` with role `offramp` for the lane's source selector whose contract is unsupported for another reason than `older_version` (21.1) |
| `QuarantinedExecution` | a row of `decode_failures` for the chain whose `topic0` is that of an execution event (20.1, 20.7) |

The view answers three questions.

- *Until when has the service seen the chain?* `SeenUntil`, on the chain's clock, and `SeenAt`, on the service's. The
  service has seen the chain up to its recorded head only when the live stream has ingested every block up to that
  head (`next_block` is above `head_number`); a position is recorded before the blocks below it are read (7.3), so
  the recorded head alone does not say so. And it has seen the chain only as far as it knows the chain's OffRamps: an
  execution on an OffRamp that the Router named after the last read of its list is in no log the service asked for.
  Both values are therefore the earlier of the recorded head and that read, each on its own clock, and both are
  absent when the live stream is behind the head or either of the two is missing.
- *From when is what it has seen complete?* `LiveFrom` is the block time of the first block of the live stream: the
  service knows nothing of the chain before it, and never will unless asked. `CoverageFrom` is the chain's **coverage
  time**. It equals `LiveFrom`, unless a backfill stream reaches into the live stream's range (its last block is at or
  above the live stream's first: the backlog of a late start, the history of a contract the filter gained, 7.1 and
  7.5). Such a stream may hold the execution of any message that was sent before the newest block of its range
  existed. While one is unfinished the chain is **catching up**, and its coverage time is the latest
  `created_head_time` among those streams: a message sent at or after it was sent when every block of those ranges
  already existed, so its execution lies in blocks the live stream reads. History below the live stream's first block
  cannot hold the execution of a message sent after that block, and asking for it changes nothing. A reaching stream
  without a recorded head time, and an OffRamp that is on record and not followed yet, make the coverage time
  unknown, with the chain catching up. `core.CoverageTime` computes it.
- *Is there a hole the service knows of?* `Incomplete`: the chain holds a quarantined log of an execution event, which
  may be the execution of any message (20.7), or the Router names an OffRamp for the lane's source chain that the
  service cannot read.

**Whether a message is judged.** The reason is the first of these that applies, and the API reports it with every
message (`core.AssessmentReason`):

| Reason | The message is not judged because |
|---|---|
| `executed` | it was executed: there is nothing to judge |
| `orphaned` | no event of it is canonical |
| `send_not_observed` | its send was never seen, so there is no time to measure from |
| `not_ready` | CCIP may not act on it yet |
| `destination_not_indexed` | its destination chain is not read |
| `destination_not_live` | the destination's status is not `live`, or the service cannot say until when it has seen the chain |
| `destination_incomplete` | the record of executions on the destination has a hole the service knows of |
| `before_coverage` | it was sent before the destination's live stream began: its execution may lie in blocks that will never be read. This does not pass with time. |
| `destination_catching_up` | it was sent before the destination's coverage time, or that time is unknown: its execution may lie in blocks that have not been read yet. This passes when the backfill completes. |
| `assessed` | (the message is judged) |

"Not flagged" must never be read as "on time" when the truth is "cannot tell".

**The judgement.** A message that is judged is late when the service has seen the destination chain for the whole
threshold after the message became ready, and found no execution. "For the whole threshold" is measured on two clocks,
and both must agree:

| Flag | Condition |
|---|---|
| `delayed` | `SeenUntil >= base + DelayedAfter` **and** `SeenAt >= source_ready_observed_at + DelayedAfter` |
| `stalled` | the same, with `StalledAfter` |
| `manual_execution_eligible` | 2.0: the state is `failed` (anyone may execute a 2.0 message again). 1.6: the state is `failed`; or the state is `committed` and `SeenUntil` exceeds the block time of the commit by more than the OffRamp's `permissionLessExecutionThresholdSeconds` as last read by the registry (21.3). With the threshold unknown, or `SeenUntil` absent, the flag is not set. |
| `reorged` | the summary's `reorged` mark (22.2); not an assessment, and set whatever the reason |

`manual_execution_eligible` is a statement about the contract's rules, not about lateness, and does not depend on the
reason either.

The first condition compares two block times: the destination chain's clock at the point up to which the service has
seen it, with the source chain's clock when the message was recorded ready. The second compares two readings of the
service's own clock, taken when it recorded those same two things. Each alone can make a message look late too early.

- A chain's head can stand still while time passes: a chain that produces a block only when there is a transaction, a
  quiet development chain. The block time taken when the message was recorded ready may then be older than that
  moment, and a rule on block times alone would start the clock too early. The service's clock does not stand still.
- The service's clock can be wrong. A constant error cancels in the difference of two readings. A step does not, and
  neither does a machine that was suspended: a rule on the service's clock alone would count time in which nothing
  was seen. The chains' block times do not step with it.

**What remains.** These are the errors the rule can still make. The API states them where they apply, and
`docs/limitations.md` lists them.

- With a base that was not witnessed, a message is flagged later than it would be with the true one. Never earlier.
- A witnessed base is exact to within `lifecycle.MaxObservationGap` plus whatever delay the provider has in advancing
  its own tags (22.3).
- On a destination chain that produces no block, no message becomes late: lateness is asserted only once a block
  newer than the due time exists. A chain that has stopped is the business of `head_stalled` and `finality_stalled`
  (25.3).
- A false "late" needs two things at once: a source chain whose head stood still before the message was recorded
  ready, and a step forward of the service's clock, by about the threshold, between the two readings. Or it needs
  chain clocks that disagree by about the threshold (section 12).
- An OffRamp that the Router named and removed again between two reads of its list (21.1) is never seen, and neither
  is an execution on it.
- Up to `registry.StatusInterval` passes between a block and the next read of the list, so a flag can appear that
  much later than the thresholds alone would have it.

**Order of reads.** Whoever applies the rule loads the destination facts first and the messages afterwards, or both in
one snapshot. An execution in a block that the view counts as seen was stored by the transaction that moved the cursor
past that block (7.3), so a reader that loads the view first finds it. The other order can pair an old list of
messages with a newer view, and flag a message whose execution was stored in between.

The rule is one pure function, `core.AssessMessage`, used by the alert evaluator and by the API alike, so a message
cannot be late in one place and on time in the other. Its rule id is `execution-delay/v1`.

### 25.2 The evaluator

The `alerts` role runs one evaluator, a singleton under the lease `alerts/evaluator` (9.1). Every
`alert.EvaluateInterval` it evaluates each enabled rule. A rule reads the database and returns, per **key**, one of:

- a **finding**: severity, title, summary, evidence;
- **clear**: the rule looked, and the condition does not hold;
- **unknown**: the rule cannot tell for this key right now.

For each rule, in one transaction that begins with `CheckFence`: a finding opens or refreshes the incident of that
rule's kind and key (`IncidentStore.Open`); a clear key resolves it; an unknown key leaves it as it is. An incident is
never resolved because the service lost sight of the thing it describes. A rule that fails is retried at the next
interval and is counted (section 30); it does not affect the other rules.

**Every message rule has a horizon.** It looks back a fixed time, its lookback (25.3). Evidence that is older stops
counting: without that, a message that will never be executed would keep an incident open for ever, and a rule's work
would grow without bound. When the only evidence of an open incident has aged out, nothing was fixed, and the incident
must not say so: it is resolved with the resolution `expired`, where every other resolution is `cleared` (9.3). To
tell the two apart, a rule that finds nothing for a key with an open incident asks once more without the lower bound
of its lookback, for one row; if there is one, the resolution is `expired`. The notification says which it is
(section 26).

The evaluator owns the incident kinds of its rules and never touches the kinds the indexer opens itself
(`all_providers_down`, `chain_halted`, `reorg_beyond_finality`, `reconciliation_mismatch`, `unsupported_contract`,
`decode_failures`). `core.IncidentKind` lists all of them; no other kind exists.

### 25.3 Rules

| Kind | Key | Finding when | Severity |
|---|---|---|---|
| `messages_delayed` | lane | at least one message of the lane that was recorded ready within `DelayedLookback` is `delayed` | `warning`; `critical` once one is `stalled` |
| `executions_failed` | lane | at least one message of the lane is in state `failed`, and its failure has stood for `FailedAfter` and is younger than `FailedLookback` | `warning` |
| `commit_unexecuted` | destination chain and source selector | 25.4 | `warning` |
| `finality_stalled` | chain | the chain's policy is `tag` and the block time of the recorded head exceeds that of the recorded finalized block by more than the chain's `FinalityStallAfter` | `critical` |
| `head_stalled` | chain | the chain's `HeadStallAfter` is not zero, a head is recorded, and the service's clock is ahead of the block time of the recorded head by more than `HeadStallAfter` | `warning` |
| `lane_cursed` | lane; `chain:<selector>` for a global curse | rule `lane-status/v1` answers "cursed" for either side (21.3) | `critical` |
| `lane_disabled` | lane | rule `lane-status/v1` answers "disabled" for either side (21.3) | `info` |

The evidence of a lane finding is the number of affected messages, the oldest of them, and up to
`alert.EvidenceLimit` message ids, oldest first. Individual messages do not get incidents: an outage that delays ten
thousand messages is one incident per lane, not ten thousand alerts.

**The three message rules** (`messages_delayed`, `executions_failed`, `commit_unexecuted`) work lane by lane, for the
lanes whose destination chain is indexed, with the destination view of 25.1, which they load first.

- A key is **unknown** when its destination cannot be judged at all: the status is not `live`, `SeenUntil` is absent,
  the view is incomplete, or `LiveFrom` or the coverage time is unknown.
- Otherwise the rule selects **candidates** in SQL, on stored columns and through an index, oldest first, at most
  `alert.ScanLimit` rows. For `messages_delayed` the conditions are the comparisons `core.AssessMessage` makes; the
  function is then applied to each candidate and is what decides, and the SQL only keeps the work small. For
  `executions_failed` and `commit_unexecuted` the conditions given below and in 25.4 are the rule itself: every row
  the query returns is a finding. `core.AssessMessage` judges lateness and nothing else.
- A key with a finding among its candidates is a finding. When the limit was reached, the evidence says that its count
  is a lower bound.
- A key without one is **clear**, unless the chain is catching up or the limit was reached, in which case it is
  unknown: what the rule did not find may be where it has not looked.

The candidates of `messages_delayed`, with `seenUntil`, `seenAt` and `coverageFrom` taken from the view:

```sql
SELECT ... FROM messages
WHERE source_selector = $source AND dest_selector = $dest
  AND source_ready AND state IN ('source_finalized', 'committed', 'failed')
  AND source_ready_head_time   <= $seenUntil - $delayedAfter
  AND source_ready_observed_at <= $seenAt - $delayedAfter
  AND source_ready_head_time   >= $seenUntil - $delayedLookback
  AND sent_at >= $coverageFrom
ORDER BY source_ready_head_time, message_id
LIMIT $scanLimit
```

The candidates of `executions_failed`:

```sql
SELECT ... FROM messages
WHERE source_selector = $source AND dest_selector = $dest
  AND state = 'failed'
  AND exec_time <= $seenUntil - $failedAfter
  AND exec_time >= $seenUntil - $failedLookback
  AND exec_time >  $coverageFrom
  AND (version = '1.6' OR send_chain_id IS NOT NULL)
ORDER BY exec_time, message_id
LIMIT $scanLimit
```

`exec_time` of a message in state `failed` is the block time of its last failed attempt (22.2). The rule counts a
failure only when all of these hold:

- it has stood for `FailedAfter`, on the destination chain's clock. A failure is often followed by a retry, and in 2.0
  a failure may be the record of somebody's incorrect call, which the executor's own attempt follows (23.1);
- the attempt lies after the destination's coverage time: an older failure may have been followed by a success in
  blocks that have not been read;
- for a 2.0 message, its send was observed. Anyone can have a 2.0 OffRamp record a failure for a message that was
  never sent, so a failure without a send is shown with its message and never counted for a lane. A 1.6 failure needs
  a committed root and a proof, and counts without a send.

A finding of `executions_failed` says that the OffRamp recorded failures which nothing has followed. It does not say
whose fault they are (23.1).

`finality_stalled` compares two block times of the same chain, so it needs no clock of the service and no assumption
about the chain's block interval. `FinalityStallAfter` defaults to three times the chain's `ExpectedFinality`, and not
less than ten minutes. Under a `depth` policy the final block moves with the head by construction, so the rule does not
apply.

`head_stalled` is the one rule that compares a chain's clock with the service's own, and it is wrong by whatever the
service's clock is wrong: a clock that runs ahead by more than `HeadStallAfter` opens the incident on every chain at
once, which is how to recognise it. The rule is `unknown`, not clear, while the chain's status is anything but
`live`: degraded or halted, catching up, or without a live stream. Then it is the service that is not looking, and an
old recorded head says nothing about the chain. It is switched off for chains that produce blocks only on demand
(section 24).

The two lane-status rules judge the sides a lane has: its OnRamp side when the source chain is indexed, its OffRamp
side when the destination chain is, or both (21.4). They are evaluated for every watched pair, whether or not the
chain on the other side is indexed. A side that a lane does not have is not a side that answers "unknown": the
result is `unknown` only when a side the lane has answers "unknown" (21.3) and no side answers the finding. A side
that is cursed or disabled is a finding whatever the other side says. Chain
health otherwise (providers, lag, reorganisations) is reported through metrics and the chain's status, not through
incidents: an incident is for something a person should look at.

Each rule can be disabled and its thresholds changed in the configuration (section 29). `GET /api/v1/alerts/rules`
lists the rules as configured; the configuration file is the only way to change them. A rule that is disabled
resolves its open incidents as `expired` at the evaluator's next pass: nothing watches them any more, and nothing is
known to have been fixed.

### 25.4 Committed and never executed (1.6)

On a 1.6 lane whose source is not indexed, the service sees commit reports and executions but no sends. A commit root
covers sequence numbers `min..max` of one source chain; each of them must eventually be executed, in an execution
event that names its sequence number. A sequence number that stays without any execution attempt is a message that is
stuck after commit, found without ever having seen it sent.

For a destination chain that can be judged (25.3) and a source selector, the rule takes the canonical roots of that
source on that chain whose block time is after the chain's coverage time, at most `CommitLookback` and at least
`CommitExecutionBudget` before `SeenUntil`, oldest first, at most `alert.ScanLimit` of them. For each it counts the
sequence numbers in `min..max` that have no canonical execution row, successful or not, from the same OffRamp for that
source selector. A count above zero is a finding. The evidence names the roots and the first missing sequence numbers.
Every time in this rule is a block time of the destination chain.

The work is bounded: a root covers at most `lifecycle.MaxRootSpan` sequence numbers (22.1), the count for one root
is one range scan of an index (`message_executions_sequence`), and one evaluation of a lane judges roots whose
spans add up to at most `alert.CommitSpanLimit` sequence numbers (a constant, 2^20). It stops before the root that
would exceed that, as it stops at `alert.ScanLimit` roots, and has then reached its limit in the sense of 25.3: a
lane with more roots or more messages than that within `CommitLookback` is a finding when one of its oldest roots
has a message missing, and unknown otherwise.

**Expired or cleared.** The question of 25.2, asked without the lower bound of the lookback, would read every root
the lane ever had. The rule asks it of the roots that have left the lookback since the incident was last found
instead. Each finding records in its evidence the lower bound of the window it was judged over (`windowFrom`). When
the rule finds a key clear that has an open incident, it reads the canonical roots of the lane whose block time lies
between that bound and the lower bound of the present window, oldest first, within the same two limits. One of them
with a sequence number that has no execution means `expired`. None, with all of them read, means `cleared`. When a
limit is reached without one, or the incident carries no such bound, the resolution is `expired`: nothing is known
to have been fixed. A read that returns as many roots as `alert.ScanLimit` allows has reached the limit, whether or
not more exist. The key is never unknown for this reason, so an incident whose messages were all executed, or
all aged out, resolves at the first evaluation that finds the key clear.

A sequence number that has only failed attempts is not missing; its message has a summary in state `failed` and is the
business of `executions_failed`.

## 26. Alert delivery

An alert is the announcement of an incident transition: opened, escalated, resolved. Incidents announce themselves on
the outbox (9.3), in the transaction of the transition, so there is exactly one message per transition, whichever part
of the service caused it.

Delivery has two stages, both outbox consumers in the `alerts` role, and neither needs a lease (9.2).

1. **Routing.** A worker claims messages of topic `incident`, reads the incident, and for every configured channel
   whose filter accepts it (minimum severity, kinds, data source) enqueues one message of topic `alert/<channel>`
   with the key of the incident message it is routing. The enqueues of one incident message are one transaction.
   After it has committed, and only then, the worker acknowledges the incident message (`Outbox.Ack`, which is a
   transaction of its own, 9.2). A crash between the two leaves the incident message claimed; when its visibility
   period ends it is routed again, and because enqueue is idempotent on the key, the second routing creates nothing.
2. **Sending.** A worker per channel claims its topic and delivers. The incident is read at delivery time, so a retry
   sends the current state; the transition and its time come from the message (the time is when the message was
   written, in the transaction of the transition).

A channel's minimum severity is compared with the severity the transition carries. For `resolved` it is compared
with the highest severity the incident had while it was open (9.3): a severity can fall before an incident ends,
and a channel that was told an incident opened or escalated is told that it ended.

Both stages work within the time of 9.2. It runs from the claim and covers reading the incident, the request and
reading the response. For a webhook, a status that arrived in that time decides the outcome: the rest of the
response is read only up to `delivery.MaxResponseBytes` and to the end of that time, and changes nothing.
Each worker's consumer name contains a token drawn when its process starts, so that the name
belongs to one worker of one process run.

A message that can never be routed or delivered is buried at once, in either stage: one whose payload cannot be
read, or which names an incident that does not exist. A message that comes back from a claim with more than
`coord.OutboxMaxAttempts` attempts is buried without another, so that one which stops its worker every time does
not return for ever. Any other failure before the request (the database, as a rule) is a failed attempt like a
failed delivery. A payload may carry fields that this version does not know; they are ignored.

Channels:

| Type | Delivery |
|---|---|
| `log` | One structured log line at a level that follows the severity. |
| `webhook` | `POST` of a JSON document (`AlertNotification` in `api/openapi.yaml`) to a configured URL, with `Idempotency-Key: <topic>/<key>`. When a signing secret is configured, `X-Sentinel-Signature: sha256=<hex>` carries the HMAC-SHA256 of the body. |

A notification of a resolved incident says how it ended: `cleared`, when the condition no longer holds, or `expired`,
when its evidence aged out of the rule's horizon and nothing is known to have been fixed (25.2). A receiver that
closes tickets on "resolved" can tell the two apart.

A webhook delivery succeeds on any 2xx status. 408, 429 and 5xx, timeouts and connection errors are retried with
full-jitter backoff, honouring `Retry-After`; any other status is permanent and the message is buried at once with
the status as its error. After `coord.OutboxMaxAttempts` a message is buried. Redirects are not followed. The URL and
the secret come from environment variables named in the configuration; they are secrets like provider URLs and never
appear in a log, an error, a metric or the API.

Three bounds of the delivery worker are constants of `internal/alert/delivery` and not settings, as the engine's
retry bounds are (7.3). A worker that finds nothing to deliver asks again after `delivery.PollInterval` (2s). The
wait before attempt `n + 1` of a message is drawn from `[0, min(MaxBackoff, BaseBackoff * 2^n)]` with
`delivery.BaseBackoff` 2s and `delivery.MaxBackoff` 10 minutes, and is never shorter than a `Retry-After` the
receiver sent, which in turn counts for at most `MaxBackoff`. Of a response the worker reads at most
`delivery.MaxResponseBytes` (64 KiB) and decides by the status alone. The package's configuration takes these
values when it is given none, so that a test can shorten them and the binary need not name them.

Delivery is at least once (9.2). Receivers de-duplicate on the idempotency key.

A channel that is removed from the configuration keeps the messages already routed to it. They stay pending and
counted (`sentinel_outbox_pending`), and are delivered if a channel of that name is configured again. Nothing
discards them; this is a stated limit.

Simulated data alerts like live data, and every notification says which it is (`dataSource`). A channel can refuse
one or the other.

## 27. Execution details

An execution event says that a message was executed, not how. The transaction that carried it says more, and it is
public. For each canonical execution row the indexer fetches the transaction once (`TransactionByHash`) and records:

- the sender and the recipient of the transaction, and its function selector;
- 1.6, when the transaction called the OffRamp directly: whether the execution was manual (`manuallyExecute`) or
  came from the DON (`execute`), by selector. A call that went through another contract leaves this unknown;
- 2.0, when the transaction called the OffRamp's `execute` directly: the verifier addresses passed in the call, which
  are the only public record of who attested to the message, and whether a gas-limit override was supplied. When the
  call went through another contract the calldata is not the OffRamp's and these stay unknown.

This runs outside the ingestion transaction, as a worker per chain under the chain's lease, because it needs a network
call per execution and must not slow ingestion down. It is idempotent: the result is a function of the transaction,
and a row is updated only while the fetched transaction is in the block the row names. A transaction the provider does
not have yet is retried later, at most `lifecycle.EnrichAttempts` times, and so is one that the provider reports in
another block than the row names: the row is not updated and the attempt counts. The pause before the next
attempt starts at `lifecycle.EnrichRetryBase` and doubles each time; the row holds when its next attempt is due.
After the last attempt the row is `unavailable`, with the reason. A provider that cannot be reached costs no
attempt and changes no row; the worker pauses for the whole chain, longer each time, until a read succeeds. The fields are optional everywhere they
appear, a message is complete without them, and `Fold` never reads them.

## 28. The HTTP API

`api/openapi.yaml` is the contract for paths, parameters and schemas. This section fixes what the document cannot
express: what the values mean, where they come from, and how the server behaves.

### 28.1 Conventions

- The API is read-only: every operation is a `GET`. It has no authentication, because everything it serves is derived
  from public chain data; an operator who does not want it public puts it behind a proxy (`docs/threat-model.md`).
- Errors are `application/problem+json`. Unknown query parameters and malformed values are `400`, not ignored.
- Chain selectors and token amounts are decimal strings, and so are the ids of incidents, reorganisations and
  reconciliation runs: none of them is safe as a JSON number. Hashes and addresses are lowercase `0x` hex. A receiver
  or token address of another chain family is hex of whatever length that family uses. Times are RFC 3339 in UTC.
- Every object derived from chain data carries `dataSource` (section 31). Every field that can be inferred carries its
  provenance, and an inferred value comes with the rule that produced it and that rule's inputs. The one short form
  is a message in a list (28.2), which names the rule and its outcome and leaves the inputs to the message's own
  resource.
- Each request runs under `api.QueryTimeout`, in one read-only transaction with one snapshot (repeatable read) and
  that timeout as its statement timeout, so that the parts of a response agree with each other. Responses carry
  `Cache-Control: no-store` and `X-Request-Id`.
- These conventions are those of the operations under `/api/v1`. `/healthz`, `/readyz` and `/metrics` are for probes
  and scrapers: they take no parameters and ignore any they are given. They accept `GET` and `HEAD`, and answer any
  other method with `405` and `Allow: GET, HEAD`. The first two answer with a small JSON object and
  `Cache-Control: no-store`; a readiness that fails is `503` with the same object, which says what is not ready.
  `/metrics` is the Prometheus text format. All three carry `X-Request-Id`.
- Every response of the listener, whatever the path and the status, carries `X-Content-Type-Options: nosniff`,
  `X-Frame-Options: DENY`, `Content-Security-Policy: frame-ancestors 'none'` and `Referrer-Policy: no-referrer`. No
  page can frame the dashboard or the API, and a browser takes each response for the type it declares. The service
  sends no policy that restricts scripts or styles.

**Paging.** A list that grows with what the chains hold is paged by an opaque cursor: messages, lanes,
reorganisations, reconciliation runs and incidents. `limit` defaults to 50 and may not exceed 200. A list that the
configuration bounds is returned whole: chains, providers, sync streams, alert rules. Lanes are paged although the
configuration bounds them too, because the bound is large: an OffRamp can serve every chain CCIP connects, and each
lane of the list costs several queries (28.4). They are sorted by source selector, then destination selector.

- The cursor encodes the sort key of the last row the server **examined** and a digest of the filters; a cursor used
  with other filters is `400`. With a filter the server applies after reading (a flag, 28.2), the last row examined
  need not be one it returned, which is what lets the next request go on from there.
- A page can be shorter than `limit`, or empty, and still have a `nextCursor`. A list has ended when, and only when,
  `nextCursor` is `null`.
- A list is read live. There is no snapshot across pages, and the data changes while a client pages through it:

  | Sort | What a client paging through can see |
  |---|---|
  | `sentAt_desc` | A message stored after the first page lies ahead of the cursor and is not returned in this pass. |
  | `sentAt_asc` | A message stored meanwhile is returned when the pass reaches it. |
  | either | A message's place changes when its send is first stored after one of its executions, or when a reorganisation moves its send to another block. Such a message can be returned twice or missed once. |
  | `updatedAt_desc` | A summary that changes moves to the front. One that changes before the pass reaches it is missed in this pass; none is returned twice. |

  A client that needs every message reads again from the start, or follows the event stream (28.6) and fetches what
  it names. `updatedAt_desc` exists for exactly that: read from the front until a row that was seen before.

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
| `sentAfter`, `sentBefore` | Bounds on `orderingTime`. A request whose `sentAfter` is not before its `sentBefore` is `400`. |
| `q` | 32 bytes of hex: a message id or a transaction hash. 20 bytes: a sender or receiver. Lowercase with the `0x` prefix, like every hash and address the API takes (28.1): it does not fold case, so a client lowercases an address copied in its checksum form. Anything else is `400`. |
| `sort` | `sentAt_desc` (default), `sentAt_asc`: by `(orderingTime, messageId)`. `updatedAt_desc`: by `(updatedAt, messageId)`; it exists to follow changes (28.1) and takes no other filter: with one, the answer is `400`, because no index serves the combination. |

A summary in the list carries its `flags` and a short `assessment`: the rule id and the reason of 25.1, labelled
inferred. Of the flags, `reorged` is a stored mark of something observed; `delayed`, `stalled` and
`manual_execution_eligible` are what the rule concluded, and its inputs are in the message's own resource (28.3).
Flags and assessment are computed when the request is served, by `core.AssessMessage` with the lane's thresholds and
the destination view of the lane (25.1); they are not stored, because they change as time passes without any event.
For the same reason no hint of the stream (28.6) announces that a message became late: a client that shows flags
reads again on a timer. The server loads the views first and the messages afterwards (25.1, "Order of reads").

A filter on `reorged` is a stored column. A filter on `delayed`, `stalled` or `manual_execution_eligible` selects
candidates in SQL (messages that are not yet executed, through the same index the page would use without the flag)
and applies the function to each, reading further candidates until the page is full or `api.FlagScanLimit` rows have
been examined in this request. The cursor then names the last candidate examined (28.1).

### 28.3 Messages: one message

`GET /api/v1/messages/{messageId}` returns the summary and:

- what the send carried: fee token and amount, token transfers (amount delivered, amount requested, source pool,
  token addresses), payload length, the finality the message asked for (mode, depth, raw bytes), the OnRamp. All of it
  is absent when the send was not observed;
- **source readiness** (22.3, rule `source-ready/v1`), always labelled inferred: whether the message is ready; the
  condition that was met and the recorded block that met it; the two times at which the service recorded it,
  `readyHeadTime` on the source chain's clock and `readyObservedAt` on its own; `witnessed`; and the rule's other
  inputs: the send's block, the requested finality, and the chain's finality policy with its `source`, which is
  `preset` for a built-in policy (section 24 gives its evidence) and `configured` for one an operator set;
- the **timeline** of 23.4;
- **events**: every event row of the message, canonical or not, with chain, block number and hash, transaction, log
  index, contract, event name, and the flags `canonical` and `final`;
- **expectations** (25.1, rule `execution-delay/v1`), always labelled inferred: the reason; and when the reason is
  `assessed`, `base`, `baseWitnessed`, `executionDue` and `stalledAt`. In every case the inputs that are not facts of
  the message: the lane's two thresholds, the destination view (`indexed`, `status`, `seenUntil`, `seenAt`,
  `liveFrom`, `coverageFrom`, `catchingUp`, `incomplete`) and, for a 1.6 message, the OffRamp's manual-execution
  threshold as the registry last read it (`manualExecutionThresholdSeconds`, `null` when it is not known);
- **latency**, in whole seconds, each present only when both of its ends are known:

  | Latency | Definition | Provenance |
  |---|---|---|
  | `endToEnd` | `executedAt - sentAt` | observed: two block times |
  | `commit` (1.6) | `committedAt - sentAt` | observed |
  | `sourceFinality` | `readyHeadTime - sentAt`, two block times of the source chain. Present only when the readiness was witnessed (22.3): otherwise the later end is only an upper bound. | inferred, `source-ready/v1` |
  | `executionAfterReady` | `executedAt - readyHeadTime`, counted as zero when negative (an execution the service saw before it recorded the message ready). With a readiness that was not witnessed it is a lower bound and is marked `lowerBound`. | inferred, `source-ready/v1` |

- anomalies recorded by the fold (22.2).

Times that are block timestamps (`sentAt`, `committedAt`, `executedAt`, `readyHeadTime`) are on the clock of the chain
they come from. A latency between two chains assumes those clocks agree (section 12).

### 28.4 Lanes and statistics

`GET /api/v1/lanes` lists lanes (21.4). For each: the two chains and whether each is indexed; the families of its
known ramps (`versions`, empty while none is known);
`onRamps` and `offRamps`, each ramp with what it reports as type and version, whether it is supported and if not why
(21.1), whether the Router names it now (`active`) and whether it is confirmed (21.1); and for each watched ramp the
status of its side as rule `lane-status/v1` gives it (21.3): the answer of each gate (`enabled`, `feeQuoterEnabled`,
`cursed`, `globallyCursed`, `routerCursed`, each true, false or unknown), the two conclusions (`enabled`, `disabled`
or `unknown`; `cursed`, `not_cursed` or `unknown`), the block and the time of the reading, and the reason for
whatever is unknown. Then the figures for a window of `windowSeconds` (default 86,400, at most 30 days). The counts
select the messages whose `orderingTime` lies in the window: how many there are, and how many of them are not yet
executed, failed, and delayed as the request is served. The median and the 95th percentile of end-to-end latency are
those of the stage `end_to_end` below for the same window, which selects by the time of the execution. A message
sent before the window and executed within it is therefore in the percentiles and not in the counts.

`GET /api/v1/stats/overview` gives the totals a landing page needs, over everything stored and without a window:
messages by state, messages not yet executed, delayed and stalled, open incidents by severity, chains by status.

Wherever a count depends on a flag (`delayed`, `stalled`), it is computed like the rule of 25.3, lane by lane, and is
a pair of a number and `lowerBound`. `lowerBound` is true when `api.FlagScanLimit` was reached for some lane, and
also when some lane could not be judged at all: a count of messages that are known to be late says nothing about
those that cannot be judged.

`GET /api/v1/stats/latency` gives the distribution of one latency over a window of at most 30 days, for one lane
(`sourceSelector` and `destSelector` together) or for all lanes (neither; one without the other is `400`): the count,
the 50th, 90th, 95th and 99th percentiles, and a histogram with fixed bucket bounds of 5, 10, 30, 60, 120, 300, 600,
900, 1,200, 1,800, 3,600, 7,200, 14,400, 43,200 and 86,400 seconds.

| Stage | Sample | Counted in the window in which this falls |
|---|---|---|
| `end_to_end` | `exec_time - sent_at` of messages in state `executed` whose send was observed | `exec_time` |
| `source_finality` | `source_ready_head_time - sent_at` of messages whose readiness was witnessed | `source_ready_head_time` |
| `commit` | `committed_at - sent_at` of 1.6 messages with a commit and an observed send | `committed_at` |
| `execution_after_ready` | `exec_time - source_ready_head_time`, zero when negative, of executed messages whose readiness was witnessed | `exec_time` |

Every sample is a difference of two block timestamps, in whole seconds. A window ends at the server's clock when the
request is served and selects by block time. Percentiles are **nearest rank** (`percentile_disc`), so each is a value
that was actually measured; with no sample they are `null`. They are computed in the database from the stored times
when the request is served: nothing is pre-aggregated. Statistics over all lanes are computed lane by lane (a lateral
join from `lanes`), so that every query here is served by an index that leads with the lane. Unwitnessed readiness is
left out of the two stages that depend on it, because its time is only a bound (22.3); the response says how many
messages were left out for that reason.

`GET /api/v1/alerts/rules` lists the rules of 25.3 as configured, with thresholds, and the names and types of the
delivery channels. It never shows a channel's URL.

### 28.5 Chains, providers, incidents

The operations for chains, providers, sync streams, reorganisations, reconciliation runs, incidents, liveness and
readiness serve the tables of part one as they are, with these additions:

- A chain's finality policy comes with its `source` (28.3) and with `expectedFinality` (section 24). Both are taken
  from the configuration of the process that answers, which is the configuration of the deployment (section 29).
  A chain that this configuration does not name, such as a stored chain that is kept disabled (29.2), is served
  with what is stored and without those two; neither it nor a message of it makes a request fail.
- A chain's ingest position is that of its live stream: the next block to read, and how many blocks lie between the
  recorded head and the last block read. It is absent while the chain has no live stream, which is the case until
  its first ramp is confirmed (21.2). There is no lag in seconds: the block time of a cursor's position is not stored.
- A sync stream is a row of `ingest_cursors`: its range, its next block, its status, and for a halted one the kind of
  halt and the reason, because the kind decides whether the stream resumes by itself (7.7). For a backfill stream that
  has made progress the API adds `blocksPerSecond`, the mean rate over the stream's whole life,
  `(next_block - from_block) / (updated_at - created_at)`, pauses included, and for an active one `etaSeconds`, the
  blocks that remain divided by that rate. Both are `null` otherwise, and always for a live stream.

Readiness is `200` when the database answers and its schema is the version the binary expects. `IncidentKind` in the API is exactly `core.IncidentKind` (25.2, 25.3). An incident's
`status` is `open` or `resolved`, and a resolved one says how it ended (`resolution`: `cleared` or `expired`, 25.2).
A provider's last error carries the kind of section 5, `canceled` included. `GET /api/v1/meta` reports `dataMode`
(section 31), the version of the binary and of the schema.

### 28.6 The event stream

`GET /api/v1/stream` is a Server-Sent Events stream of **hints**: it says that something changed and which object,
never what the new value is. A client fetches the object through the operations above. The stream therefore cannot
serve stale or partial data, and losing an event costs freshness, not correctness; the dashboard also refreshes on a
timer.

How a hint travels:

1. The transaction that changes a row calls `pg_notify` on the channel `sentinel_events` with a small JSON payload
   (`core.Hint`) that names a topic and the object. PostgreSQL delivers it when and only if the transaction commits,
   and delivers identical payloads of one transaction once. For `chain_state` (topic `chain`), `provider_status`
   (`provider`), `ingest_cursors` (`sync`), `reorgs` (`reorg`), `incidents` (`incident`) and `lane_contracts`
   (`lane`: its status columns, its confirmation, and a pair that is added or deleted) a trigger does this, so the
   packages that write those tables know nothing of the stream.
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
   arrive within `api.StreamCoalesce`, and sends each client the events it subscribed to (`topics`). A write to a client that does not finish within
   `api.QueryTimeout` ends that client's stream; the client connects again by itself.

| Event | Sent when | Data |
|---|---|---|
| `chain.updated` | a chain's position or status changed | chain selector |
| `provider.updated` | provider statuses of a chain were written | chain selector |
| `sync.updated` | a cursor of a chain moved | chain selector |
| `reorg.detected` | a reorganisation was recorded | reorg id, chain selector |
| `incident.updated` | an incident opened, changed or resolved | incident id |
| `lane.updated` | a lane's contracts or their status changed | lane id |
| `message.updated` | a summary changed | message id, lane id |
| `messages.changed` | more summaries of a lane changed than one hint lists | lane id, count |
| `resync` | hints may have been lost | `{}`; the client refetches what it shows |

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
validates it and prints the effective configuration with every secret replaced by `<set>` or `<unset>`. All processes
of one deployment are started with the same file: the lane thresholds, for one, are read by the API and by the alert
evaluator, and two files would make them disagree about which message is late.

```yaml
database:
  urlEnv: SENTINEL_DATABASE_URL
http:
  listen: 127.0.0.1:8080
log: { level: info, format: json }

chains:
  - preset: ethereum-mainnet          # section 24: ids, finality, timing, router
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
    networkType: local
    finality: { mode: tag }
    router: "0x5FbDB2315678afecb367f032d93F642f64180aa3"
    pollInterval: 500ms
    liveLagBlocks: 20
    headStallAfter: 0s
    expectedFinality: 10s
    providers: [ { name: anvil, url: http://127.0.0.1:8545 } ]

alert:
  delayedAfter: 15m
  stalledAfter: 2h
  lanes:
    - { source: ethereum-mainnet, dest: arbitrum-mainnet, delayedAfter: 25m }
  rules:
    lane_disabled: { enabled: false }
  channels:
    - { name: log, type: log }
    - name: ops
      type: webhook
      urlEnv: SENTINEL_WEBHOOK_URL
      secretEnv: SENTINEL_WEBHOOK_SECRET
      minSeverity: warning
      dataSources: [live]
```

### 29.1 Keys

Every key the file can contain is listed here. Any other key is an error, at every level.

**Top level.**

| Key | Contents |
|---|---|
| `database` | `url` or `urlEnv`, exactly one. `maxConns` (default 20). |
| `http` | `listen` (default `127.0.0.1:8080`). `staticDir`: serve the dashboard from this directory (default empty: API only). `corsOrigins` (default none). |
| `log` | `level`: `debug`, `info`, `warn` or `error` (default `info`). `format`: `json` or `text` (default `json`). |
| `chains` | The chains to index, one entry each. |
| `rpc`, `chain`, `ingest`, `coord`, `maintenance`, `registry`, `lifecycle`, `alert`, `api` | The parameters of section 17 with that prefix, each under its name in lower camel case: `rpc: { maxAttempts: 6 }`, `alert: { scanLimit: 5000 }`. A parameter that section 17 gives per chain is set on the chain. |
| `alert.lanes`, `alert.rules`, `alert.channels` | Below. |

**A chain.** With a `preset`, every key marked ● comes from section 24 and may be overridden. Without one, those keys
are required unless a default is given.

| Key | | Meaning |
|---|---|---|
| `preset` | | A chain of section 24, by the name its table gives. |
| `name` | ● | Unique short name (`[a-z0-9-]`, at most 32 characters), used in metrics, logs, lease names and commands. |
| `chainId`, `selector` | ● | The EVM chain id; the CCIP chain selector as a decimal string. |
| `displayName` | ● | Default: the name. |
| `networkType` | ● | `mainnet`, `testnet` or `local`. |
| `dataSource` | ● | `live` or `simulated` (section 31). Default: `simulated` for `local`, `live` otherwise. |
| `finality` | ● | `{ mode: tag, tagOffset: 0, safeTag: true }` or `{ mode: depth, depth: N, safeTag: true }` (6.1). `tagOffset` defaults to 0 and `safeTag` to true. |
| `router` | ● | Address of the chain's Router (21.1). |
| `pollInterval`, `liveLagBlocks`, `headStallAfter`, `expectedFinality` | ● | Section 24. `headStallAfter: 0s` switches the rule `head_stalled` off for the chain. |
| `finalityStallAfter` | | Default: three times `expectedFinality`, and not less than ten minutes (25.3). |
| `start` | | Where the live stream begins when the chain is first started (7.1): `finalized` (the default), `{ block: N }` or `{ headMinus: N }`. It has no effect once the chain has a live cursor. |
| `remoteSelectors` | | Selectors of chains that are not configured, whose lanes with this chain are discovered all the same (21.1 step 3). Default: none. |
| `extraContracts` | | Ramps added by hand (21.1), each `{ address, role, family, remoteSelector }` with `role` `onramp` or `offramp` and `family` `"1.6"` or `"2.0"`. Default: none. |
| `providers` | | The chain's JSON-RPC endpoints, in order of preference. |

**A provider.**

| Key | Meaning |
|---|---|
| `name` | Unique within the chain. The service refers to the provider by this name, and shows the scheme and host of its URL beside it unless `hideHost` is set (5.2). |
| `url` or `urlEnv` | Exactly one. `url` is for keyless public endpoints: it stands in the file, and `config check` prints it as it is written, path included. An endpoint whose URL carries a key, in its path or anywhere else, is given by `urlEnv`. |
| `optional` | Only with `urlEnv`: the provider is left out when the variable is not set. Default: false, and an unset variable is an error. |
| `hideHost` | The host name is a secret too (5.2). Default: false. |
| `timeout`, `ratePerSecond`, `burst`, `maxConcurrency`, `maxBatch`, `maxRange`, `maxResponseBytes` | Override the `rpc` parameter of the same name for this provider. |

**Lane thresholds.** `alert.delayedAfter` and `alert.stalledAfter` hold for every lane. An entry of `alert.lanes`,
`{ source, dest, delayedAfter, stalledAfter }`, overrides one or both for one lane; `source` and `dest` are chain
names or decimal selectors.

**Rules.** `alert.rules` maps a rule kind of 25.3 to `{ enabled }`. Every rule is enabled by default. A rule's
thresholds are the `alert` parameters of section 17.

**A channel** (section 26).

| Key | Meaning |
|---|---|
| `name` | Unique. |
| `type` | `log` or `webhook`. |
| `minSeverity` | `info` (default), `warning` or `critical`. |
| `kinds` | Incident kinds to deliver. Default: all. |
| `dataSources` | `live`, `simulated` or both. Default: both. |
| `urlEnv` | `webhook`: the variable that holds the URL. Required. |
| `secretEnv` | `webhook`: the variable that holds the signing secret. Without it, deliveries are not signed. |

### 29.2 Rules

Validation reports every problem it finds, not the first.

- Durations are Go duration strings (`90s`, `168h`). Addresses are 20-byte hex. Selectors are decimal strings.
- A chain name, a chain id and a selector are unique among the chains; a provider name within its chain; a channel
  name; a lane among `alert.lanes`.
- **Secrets never appear in the file.** A database URL, a provider URL that carries a key, a webhook URL and a signing
  secret are named by environment variable (`...Env`). A literal `url` that contains user information or a query
  string is rejected. A variable named by `secretEnv` holds a value: an empty one is refused, because deliveries
  that the file says are signed would go out unsigned.
- `networkType: local` requires `dataSource: simulated`, and `mainnet` and `testnet` require `live` (section 31).
- A finality policy has a `depth`, of at least one, under `mode: depth` only, and a `tagOffset` under `mode: tag`
  only (6.1).
- Every interval, timeout, period, lookback and threshold is a duration above zero, and every limit, batch size,
  span, count of workers or attempts, rate, burst and concurrency is at least one. A zero would stop the work the
  value bounds, not bound it. The exceptions are values for which zero has a meaning: `headStallAfter` (zero
  switches the rule off), `tagOffset`, and `rpc.historyFloorSlack` (no slack: every refusal of an old block counts
  as a history limit). A rate is a finite number. `maxRange`, of the pool or of a provider, has no default: left
  out, there is no known limit, and a value given is at least one. `ingest.initialSpan` is at most
  `ingest.maxSpan`, and `lifecycle.maxObservationGap` is at least twice the largest poll interval of the configured
  chains (22.3).
- A file holds one YAML document. Anchors, aliases and merge keys are refused: the format needs none of them.
- A literal `url` has no fragment, and `hideHost` is accepted only next to `urlEnv`: a host that must stay out of
  logs cannot be written into the file (5.2).
- A chain needs at least one provider that is not optional, or one optional provider whose variable is set. A chain
  that ends up with a single provider is accepted, and `run` logs a warning that names the chain: with one provider,
  every second read of section 8 goes to the provider that gave the first.
- For every lane, `delayedAfter` is at least one minute and at most `stalledAfter`. `alert.delayedLookback` is longer
  than every `stalledAfter`, `alert.failedLookback` longer than `alert.failedAfter`, and `alert.commitLookback` longer
  than `alert.commitExecutionBudget`.
- `coord.deliveryTimeout` is at most half of `coord.outboxVisibility`.
- `lifecycle.maxObservationGap` is at least twice the longest `pollInterval`: a shorter one would discard the
  positions of a chain that is being followed normally, and no message of it would ever be witnessed (22.3).
- The role `indexer` needs at least one chain. The roles `api` and `alerts` read the chains from the same file.

`internal/config` owns the file format and the presets. It maps the file onto the configuration structs of the other
packages and is the only package that reads the environment.

At start-up the indexer role writes the configured chains to table `chains`, through `internal/chain`, which owns the
table: the file is the source of truth. A
stored chain that the file no longer names is kept with `enabled` false; its data stays, nothing follows it, and for
25.1 it is not indexed. The role refuses to start when a stored chain's name, selector or finality policy differs
from the file, unless `--accept-chain-change` is given. A changed policy changes what "final" meant for data that is
already stored. A changed name or selector changes a unique key of the chain's row, and PostgreSQL then locks the
row against the inserts of a running service, which no other statement does (7.3): the other processes are stopped
first. A start cannot give a chain a name or a selector that is stored for another chain, even when that other
chain's own name or selector changes in the same start (an exchange between two chains, or a rotation among
several): the role refuses it with a message that names the chains, and the change is made in two steps.

## 30. Protocol metrics

In addition to section 16. `source` and `dest` are chain names where the chain is configured and decimal selectors
otherwise; both are bounded by the lanes of the indexed chains.

A counter of work done inside a transaction moves when the work is done, not when the transaction commits: the
functions that do the work run in a transaction their caller commits (section 10). A transaction that then fails to
commit is rare (a lost lease, a lost connection); its work is done again and counted again, so such a counter can run
ahead of the tables by the work of failed transactions. The tables are the record. The counters show rates.

| Metric | Type | Labels | Counts or measures |
|---|---|---|---|
| `sentinel_ccip_events_total` | counter | `chain`, `event` (`send`, `commit_root`, `execution`), `version` | Event rows inserted. A log that is delivered again and changes nothing is not counted; one that reappears after a reorganisation, in another block, is. |
| `sentinel_ccip_decode_failures_total` | counter | `chain`, `reason` (the reason codes of 20.7) | Logs put into quarantine, once per log. |
| `sentinel_ccip_quarantined_logs` | gauge | `chain` | Logs in quarantine now, read from the database on each scrape. |
| `sentinel_lifecycle_project_duration_seconds` | histogram | `chain`, `source` (the batch source of 7.4) | The time one call of `Project` took. |
| `sentinel_lifecycle_summaries_written_total` | counter | `chain` | Summary rows inserted or changed. A fold that reproduces the stored row is not counted. |
| `sentinel_messages_pending` | gauge | `source`, `dest`, `state` (`sent`, `source_finalized`, `committed`, `failed`) | Messages in that state now, read from the database on each scrape. |
| `sentinel_message_execution_latency_seconds` | histogram | `source`, `dest`, `version` | `exec_time - sent_at` of a message that a live batch moved to `executed` and whose send is known. |
| `sentinel_message_finality_latency_seconds` | histogram | `chain` | `source_ready_head_time - sent_at` of a message whose readiness was witnessed (22.3), when it is recorded. |
| `sentinel_messages_executed_before_ready_total` | counter | `source`, `dest` | Messages whose first execution is stored while their send is stored and not recorded ready (23.2). A message whose send the service has not seen is not counted: nothing is known about its readiness. An execution that a reorganisation removes and brings back is counted again. |
| `sentinel_lifecycle_enrichment_total` | counter | `chain`, `outcome` (`ok`, `retry`, `gave_up`) | Attempts to fetch the transaction of an execution (section 27). |
| `sentinel_registry_discoveries_total` | counter | `chain`, `outcome` (`ok`, `error`) | Discovery runs (21.1). |
| `sentinel_registry_contracts` | gauge | `chain`, `role`, `supported` | Contracts on record. |
| `sentinel_registry_unconfirmed_pairs` | gauge | `chain` | Pairs waiting for confirmation (21.1). |
| `sentinel_registry_status_checks_total` | counter | `chain`, `outcome` (`ok`, `error`) | Status checks (21.3), each with its read of the Router's OffRamp list. |
| `sentinel_registry_ramps_read_age_seconds` | gauge | `chain` | The service's clock minus `ramps_read_at`: how old the knowledge of the chain's OffRamps is (25.1). Absent while there is none. |
| `sentinel_lane_side_status` | gauge (0 or 1) | `chain`, `role`, `remote`, `status` (`enabled`, `disabled`, `cursed`, `unknown`) | The conclusions of rule `lane-status/v1` for a side (21.3), the rule taken over the gates of every pair the status check reads for the side. Four series for each side, each 1 while its statement holds and 0 while it does not: `enabled` and `disabled` state the configuration conclusion, `cursed` the curse conclusion, and `unknown` is 1 while either conclusion is unknown. A side with no such pair has no series. |
| `sentinel_alert_evaluations_total` | counter | `rule`, `outcome` (`ok`, `error`) | Evaluations of a rule. |
| `sentinel_alert_evaluation_duration_seconds` | histogram | `rule` | The time one evaluation took. |
| `sentinel_alert_keys` | gauge | `rule`, `result` (`finding`, `clear`, `unknown`) | Keys by the result of the last evaluation (25.2). A rule that says `unknown` for most of its keys is not watching anything. |
| `sentinel_alert_deliveries_total` | counter | `channel`, `outcome` (`ok`, `retry`, `buried`) | Delivery attempts. |
| `sentinel_alert_delivery_duration_seconds` | histogram | `channel` | The time one delivery attempt took. |
| `sentinel_http_requests_total` | counter | `route`, `status` | Requests served. |
| `sentinel_http_request_duration_seconds` | histogram | `route` | The time from the first byte of a request read to the last of its response written; streams are not measured. |
| `sentinel_stream_clients` | gauge | | Open event streams of this process. |
| `sentinel_stream_events_total` | counter | `event` | Events sent to clients, one per client. |
| `sentinel_stream_resyncs_total` | counter | `reason` (`connect`, `overflow`, `listener`) | `resync` events sent, one per client. |

The two latency histograms count what the process saw happen. They restart with the process and count a reorganised
execution again when it reappears; the API's statistics (28.4), computed from stored times, are the figures of record.
The gauges that are read from the database on each scrape use indexes that cover only what they count (the messages
that are not yet executed, the quarantine), and a scrape that cannot read them within two seconds reports the gauge
as absent, not as zero. `route` is the path template of the OpenAPI document, never the path as requested.

## 31. Simulated and live data

Every chain is configured as `live` (a public network) or `simulated` (a local development chain, or synthetic data).
The label is stored with the chain and follows everything derived from it:

- a message, a lane, a reorganisation, a provider status and an incident carry the `dataSource` of their chain; a
  message or lane with one simulated side is simulated, and a side whose chain is not configured has no label of its
  own, so the configured side decides;
- `GET /api/v1/meta` reports `dataMode`: `live`, `simulated`, or `mixed` when chains of both kinds are configured;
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
| `SimRouter` | Router | `typeAndVersion`, `getOnRamp`, `getOffRamps`, `getArmProxy`, `ccipSend`; an owner sets and removes ramps. |
| `SimOnRamp20`, `SimOffRamp20` | 2.0 ramps | The OnRamp builds the packed message of 20.2 on chain, numbers it, and emits `CCIPMessageSent` with `messageId = keccak256(encodedMessage)`. The OffRamp's `execute` has the real selector, calls the receiver, keeps the per-message state and follows the rules of 20.4: one failure at most, a failed retry reverts, a second success reverts. |
| `SimOnRamp16`, `SimOffRamp16` | 1.6 ramps | 1.6 sends, commit reports with one or more roots, executions with the 1.6 event; the calls that stand for `execute` and `manuallyExecute` carry the real selectors. |
| `SimFeeQuoter` | FeeQuoter | `typeAndVersion`, with the version chosen at deployment, and `getDestChainConfig`, whose first field an owner switches. |
| `SimRMN` | RMN remote, and the Router's ARM proxy | `isCursed(bytes16)`, `isCursed()`, and an owner who curses and lifts. One instance is the ramps' `rmnRemote` and another is what `SimRouter.getArmProxy()` returns, so that the curses of 21.3 can differ. |
| `SimReceiver` | a receiving application | Succeeds, or reverts on request, so that failed executions and retries can be produced. |

Every ramp answers `typeAndVersion`, `getStaticConfig` and, for its remote chains, `getDestChainConfig` or
`getSourceChainConfig`. The OnRamps answer `getDynamicConfig` with their FeeQuoter, and `SimOffRamp16` answers it
with its manual-execution threshold. An owner can change what each of them answers, so that a lane can be disabled
and a ramp can be made to look like one the service does not support.

The contracts are written for this project and contain no code of Chainlink's. That is a choice, not a claim about
what the law requires. Chainlink's ramps, Router and FeeQuoter are published under the Business Source License 1.1,
which allows copying and non-production use; a copy would remain under that licence, with its notice, inside a
repository that is otherwise MIT, and the project prefers one licence throughout. Chainlink's codec libraries and
client interfaces are MIT and could have been reused with their notices; they are not, so that the harness and the
decoders (20.8) do not share code that could hide the same mistake in both. What the project's contracts have in
common with Chainlink's is what they must have to stand in for them: the signatures of events and functions, and
the formats those carry, each written again from its definition: the packed message of 20.2, the message id of 20.5,
and the hash of an executed 1.6 message, whose preimage follows Chainlink's field for field because the event
carries that hash. The rules the contracts enforce are the project's own model of the rules Chainlink's enforce,
written after reading them. Whether a declaration of such a signature, or the same hash computed over the same
fields, is a derivative work is a legal question this document does not answer; it is listed for the publication
decision (`docs/research/chainlink-local.md` section 6, `docs/adr/0021`).

Chainlink Local was considered and does not fit (same note, sections 4 and 5). Its local mode runs both sides in one
transaction on one chain, without ramps, and emits neither `CCIPMessageSent` nor `ExecutionStateChanged`. Its fork
mode uses the real contracts, but inside one test process: its forks are not reachable over JSON-RPC, so a separate
indexer cannot follow them.

So that nobody reads more into a green run than it shows:

| Proved by the local chains | Not proved by them |
|---|---|
| Ingestion over real JSON-RPC, from a real node, with real reorganisations and real finality tags | That real CCIP contracts emit what the simulator emits. The golden fixtures prove that for the decoders (20.8). |
| The whole path from a log to the API and the dashboard | Anything about CCIP's off-chain behaviour: who executes, when, and why not |
| The state machine and the detection rules under scripted timing, failure and retry | Latency figures: simulated latencies are whatever the script chose |

### 32.2 The simulator

`internal/sim` drives the contracts: deploy, send, commit, execute, fail, retry, curse, reorganise. It signs nothing
and holds no key. Transactions are sent from the development node's unlocked accounts. Before it sends anything it
checks each node twice: the node reports a chain id that the simulator's configuration lists, and the node answers
`anvil_nodeInfo`, a method that only a development node has. It refuses the chain id of every network in the chain
presets (section 29), whatever its configuration lists: a mistaken flag cannot point the simulator at a public
network. `cmd/simulator` wraps it as a traffic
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
(`internal/testkit/rpcserver`), which injects the provider faults itself, with a fault proxy in front of the
database. `internal/ccip/synth`
produces the logs: synthetic events with valid encodings, used by these tests, by the benchmark and by nothing in
production. Each scenario ends with the same assertion, the one that matters: when the dust has settled, every
message's summary equals the fold of the events the scripted chain holds as canonical, no event is missing, and none
is counted twice. One kind of script ends differently, here and in the model tests of the packages: when the chain
replaces a block the service had recorded as final, the service halts the chain and changes nothing (7.4), so what
is stored cannot equal the chain as it now is. For such a script the assertion is the halt with its reason, and
that every stored row is as it was before the replacement was seen.

| Scenario | Fault injected |
|---|---|
| Duplicate events | A stored range read and written again (a rollback that orphaned blocks which are still canonical, an operator's rewind); overlapping backfill and live ranges; a provider that repeats logs within an answer, which the client refuses (5.1), so that the range is read again. |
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
explicit choice, made with the chain's configured start before the first run (7.1).

No test in `make verify`, `make integration` or `make e2e` touches the internet. `make live-check` is a separate,
opt-in command (`sentinel live-check`) that runs discovery and a short read against the public endpoints, writes
nothing anywhere, and reports what it found; its output is evidence that live mode works on the day it was run, and is
recorded with its date.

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
