# CCIP Sentinel architecture: a map

This document is a map of the system for an engineer who wants to find things in the code. It explains how the parts fit
and points at the place that has the detail. The contract is [the specification](spec/ARCHITECTURE.md); where this
document and the specification differ, the specification wins. Section numbers in link text refer to the specification.
The database has its own document: [database.md](database.md).

The [README status section](../README.md#status) says what is implemented today. This document describes the design as
the specification gives it. Two things the specification describes are not on `main` yet: the workers that read
back-fill ranges (the ranges are recorded) and the operations behind `sentinel chain inspect` and `chain resume`.
They are named where they matter.

## What the system is

CCIP Sentinel is an observer. Its only inputs are what any member of the public can read from a chain over JSON-RPC:
event logs, block headers, transactions and view calls ([1 Scope](spec/ARCHITECTURE.md#1-scope)). From the logs of the
CCIP contracts it reconstructs the lifecycle of each cross-chain message in PostgreSQL, measures how long each step
took, and detects messages that are late, failed or stuck. It serves the result through a read-only HTTP API, an event
stream, Prometheus metrics, webhook alerts and a React dashboard. Everything it reports is either observed (a log it
read, with its block recorded) or inferred (derived by a named rule, with the rule's inputs recorded).

What it is not:

- It never sends a transaction and holds no keys.
- It has no access to the off-chain oracle networks that carry out CCIP. What those networks do shows on a chain only
  when it ends in a log.
- It is not affiliated with Chainlink Labs.

## Components

Each box names the Go package that implements it. The process role (`indexer`, `alerts`, `api`) says which part of
`sentinel run --roles` starts it ([4 Process model](spec/ARCHITECTURE.md#4-process-model)). The dashed edges are
signals, not data.

```mermaid
flowchart LR
  subgraph EXT["Outside the service"]
    CHAINS["EVM chains<br/>public JSON-RPC providers"]
    HOOK["Webhook receivers"]
    BROWSER["Browser"]
    PROM["Prometheus"]
    GRAF["Grafana"]
  end

  subgraph IDX["indexer role"]
    POOL["rpc: provider pool<br/>rate limits, retries, circuit breakers"]
    VIEW["chain: tracker and block window"]
    REG["registry: contract discovery<br/>and lane status"]
    ENG["ingest: live stream and rollback"]
    REC["ingest: finality reconciler"]
    BACK["ingest: back-fill cursors<br/>(workers in progress)"]
    PROJ["lifecycle: message projector<br/>decoding through ccip"]
    ENR["lifecycle: execution enrichment"]
    RET["maintenance: retention job"]
  end

  DB[("PostgreSQL<br/>the only stateful dependency")]

  subgraph ALR["alerts role"]
    EVAL["alert: evaluator and rules"]
    DELIV["alert/delivery: routing and sending"]
  end

  subgraph API["api role"]
    HTTP["api: HTTP API"]
    STREAM["api: event stream"]
  end

  CHAINS --> POOL
  POOL --> VIEW
  POOL --> REG
  POOL --> ENG
  POOL --> REC
  POOL --> ENR
  REG -- "log filter" --> ENG
  VIEW --> ENG
  ENG -- "inside one transaction" --> PROJ
  REC -- "repairs, inside one transaction" --> PROJ
  ENG --> DB
  REC --> DB
  PROJ --> DB
  REG --> DB
  VIEW --> DB
  POOL -- "provider health" --> DB
  ENR --> DB
  RET --> DB
  ENG -.-> BACK
  BACK --> DB

  DB --> EVAL
  EVAL -- "incidents and outbox rows" --> DB
  DB --> DELIV
  DELIV --> HOOK

  DB --> HTTP
  DB -. "NOTIFY hints" .-> STREAM
  HTTP --> BROWSER
  STREAM --> BROWSER

  IDX -. "metrics" .-> PROM
  ALR -. "metrics" .-> PROM
  API -. "metrics" .-> PROM
  PROM --> GRAF
```

Four things the picture does not show:

- Every process, whatever its roles, serves `/healthz`, `/readyz` and `/metrics` on its HTTP listener. The `api` role
  adds `/api/v1` and, when `http.staticDir` is set, the dashboard files.
- The incident store (`internal/incident`) and the outbox and leases (`internal/coord`) are libraries used by the
  `indexer` and `alerts` roles. The indexer opens incidents (for example `chain_halted`); the evaluator opens the
  others ([9.3 Incidents](spec/ARCHITECTURE.md#93-incidents)).
- The retention job is a singleton under a lease, and the execution enrichment worker runs under the chain's lease.
- Back-fill: the engine records ranges of history it sets aside as `ingest_cursors` rows of kind `backfill`
  ([7.1](spec/ARCHITECTURE.md#71-streams-and-cursors)). The worker that reads them is described by
  [7.6](spec/ARCHITECTURE.md#76-bounded-work-and-back-pressure) and is not merged yet.

## One log, from the provider to the dashboard

The central rule is that the raw log, the decoded event and the message summary are written in **one database
transaction**, together with the chain's cursor. A crash at any point rolls all of it back, and the range is read
again ([7.3 The write transaction](spec/ARCHITECTURE.md#73-the-write-transaction),
[10 Projection seam](spec/ARCHITECTURE.md#10-projection-seam),
[22.4 Project](spec/ARCHITECTURE.md#224-project)).

```mermaid
sequenceDiagram
  participant P as Provider (JSON-RPC)
  participant R as rpc.Pool
  participant E as ingest.Engine
  participant D as PostgreSQL
  participant L as lifecycle.Projector
  participant A as api
  participant B as Browser

  E->>R: Logs for the filter and the range
  R->>P: eth_getLogs and the anchor header
  P-->>R: logs and header
  R-->>E: logs and anchor
  E->>R: headers of the blocks that hold logs
  R-->>E: headers, checked against the log block hashes
  E->>D: BEGIN
  E->>D: CheckFence on the lease, lock the live cursor
  E->>D: block window rows, then the raw_logs rows
  E->>D: chain position
  E->>L: Project(change) inside the same transaction
  L->>D: decode, then event rows (message_sends, message_executions, commit_roots)
  L->>D: facts (final, ready), lanes, lock summaries in message id order
  L->>D: Fold, then write the changed messages rows
  L->>D: pg_notify one hint per changed lane
  E->>D: advance the cursor and COMMIT
  D-->>A: the hint is delivered when the transaction has committed
  A-->>B: Server-Sent Event that names what changed
  B->>A: GET /api/v1/messages
  A->>D: read-only, repeatable-read query on messages
  D-->>A: rows
  A-->>B: JSON
```

Step by step, with the package that does each:

1. **Read.** `ingest.Engine` asks its pinned provider for a range of logs. `rpc.Pool` applies the provider's rate limit,
   retries and circuit breaker and issues `eth_getLogs`. The answer comes with an anchor header, so that the logs can
   be tied to the block hashes of one chain ([5.1](spec/ARCHITECTURE.md#51-anchored-range-reads)).
2. **Check.** The engine fetches the headers of the blocks that hold logs and requires every log's block hash to equal
   the header at its height, and the newest stored block to still be there. A mismatch means the provider changed its
   mind between two calls, and the cycle starts again ([7.2](spec/ARCHITECTURE.md#72-the-live-cycle)).
3. **Fence and lock.** The transaction starts with `coord.Leases.CheckFence`, which share-locks the lease row, and locks
   the live cursor `FOR UPDATE`.
4. **Store the raw log.** `chain.Store` appends the log-block headers to the block window. The engine inserts the logs
   into `raw_logs`; a log that is stored already changes nothing.
5. **Project.** `lifecycle.Projector.Project` receives the batch and the position. It decodes each log with `ccip`
   by its first topic, inserts event rows, marks events final and sends ready, locks the lane rows and then the
   summary rows in message id order, computes each summary with the pure function `lifecycle.Fold`, and writes the
   summaries that changed. A log that does not decode is quarantined in `decode_failures` and the batch goes on
   ([20.7](spec/ARCHITECTURE.md#207-logs-that-cannot-be-decoded)).
6. **Announce.** The projector calls `pg_notify` for each lane whose summaries changed. PostgreSQL delivers the
   notification only if the transaction commits. Triggers announce the tables of the other packages
   ([28.6](spec/ARCHITECTURE.md#286-the-event-stream)).
7. **Commit.** The engine moves the cursor's `next_block` past the range and commits. Cursor, raw logs, event rows and
   summaries become visible together.
8. **Serve.** Every `api` process holds one `LISTEN` connection and sends its clients a hint. A hint says what changed,
   never the new value. The client fetches the object through `/api/v1`, which runs a read-only repeatable-read
   transaction ([28 The HTTP API](spec/ARCHITECTURE.md#28-the-http-api)).

What happens later to the same data: the finality reconciler reads the range again through another provider once it is
final and repairs differences ([8](spec/ARCHITECTURE.md#8-finality-reconciliation)); a reorganisation marks rows
`canonical = false` and the projector folds the affected summaries again
([7.4](spec/ARCHITECTURE.md#74-rollback)); the evaluator reads `messages` and opens incidents
([25.2](spec/ARCHITECTURE.md#252-the-evaluator)).

## Package map

The ownership column is the table in [3 Repository layout](spec/ARCHITECTURE.md#3-repository-layout), checked against
the SQL in each package: only the owner has an `INSERT`, `UPDATE` or `DELETE` for its tables. Interfaces are from
`internal/core`; "implements" and "uses" are checked against the code.

| Package | What it does | Tables it owns | `core` interfaces |
|---|---|---|---|
| `cmd/sentinel` | The binary: flags, wiring, role supervision, signal handling, the probe and metrics listener, the dashboard files. | none | uses `LeaseRunner`, `LeaseManager`, `PruneFunc` through the packages it connects |
| `cmd/simulator` | Drives the harness contracts on local development chains to produce traffic. | none | uses `Clock` |
| `internal/core` | Domain types, interfaces between packages, the error taxonomy, `Clock`. Imports only the standard library and pgx types. | none | defines all of them |
| `internal/store` | Connection pool, `InTx`, `Classify` (separates a retryable database error from one that never succeeds). | none | none |
| `internal/store/migrate` | The forward-only migration runner. Creates `schema_migrations`. | `schema_migrations` | none |
| `internal/rpc` | JSON-RPC client and the provider pool: rate limits, retries, circuit breakers, pinning, probes, the provider status writer. | `provider_status` | implements `ChainClient`, `Pinner`, `ProviderReporter`, `ProviderNamer` |
| `internal/chain` | Finality policy, observation of a chain, the stored block window, the position and status of a chain, the chain registry written from configuration. | `chains`, `blocks`, `chain_state` | implements `ChainView`, `BlockWindow`, `BlockWindowWriter`; uses `ChainClient` |
| `internal/ingest` | The engine (live stream, rollback, halting), the finality reconciler, back-fill cursors, two prune functions. | `raw_logs`, `ingest_cursors`, `reorgs`, `reconciliation_runs` | uses `Pinner`, `ChainView`, `BlockWindowWriter`, `LeaseManager`, `IncidentStore`, `LogSink`, `LogRetrier`; implements `PruneFunc` twice |
| `internal/coord` | Leases with fencing tokens, the lease runner, the transactional outbox. | `leases`, `outbox` | implements `LeaseManager`, `LeaseRunner`, `Outbox`, `PruneFunc` |
| `internal/incident` | Opens, refreshes and resolves incidents and enqueues the alert transition in the same transaction. | `incidents` | implements `IncidentStore`; uses `Outbox` |
| `internal/maintenance` | The retention job. Calls the prune functions it is given; imports none of the packages that own the tables. | none | uses `LeaseRunner`, `LeaseManager`, `PruneFunc` |
| `internal/ccip` | Decoding of CCIP events and of view-call results. Pure functions. `internal/ccip/synth` builds synthetic logs for tests. | none | imports only `core` |
| `internal/registry` | Contract discovery from the Router, confirmation of pairs at a final block, lane status gates. | `contracts`, `lane_contracts` | uses `Pinner`, `ChainClient`, `ChainView`, `BlockWindowWriter`, `LeaseManager`, `IncidentStore` |
| `internal/lifecycle` | The message projector, `Fold`, execution enrichment, retry of quarantined logs, retention of its rows. | `message_sends`, `message_executions`, `commit_roots`, `messages`, `lanes`, `decode_failures` | implements `LogSink`, `LogRetrier`, `PruneFunc`; uses `Pinner`, `LeaseManager`, `IncidentStore` |
| `internal/alert` | The evaluator and the detection rules. | none | uses `LeaseRunner`, `LeaseManager`, `IncidentStore` |
| `internal/alert/delivery` | Routes incident transitions to channels and sends them (log and webhook). | none | uses `Outbox` |
| `internal/api` | The read-only HTTP API, the event stream, the probes. Reads tables it does not own. | none | uses `Clock` |
| `internal/config` | Loads and validates the configuration file, chain presets, and maps it onto each package's configuration struct. | none | none |
| `internal/buildinfo` | Version, commit and build date; the `sentinel_build_info` metric. | none | none |
| `internal/sim` | Drives the harness contracts. `internal/sim/artifacts` holds their compiled form, and `internal/sim/artifacts/gen` is the program that writes it (`make sim-artifacts`). Imported only by `cmd/simulator` and tests. | none | uses `Clock` |
| `internal/testkit` | Fake clock, scripted fake chain, per-test database; `rpcserver` and `faultproxy` below it. Imported only by test files and by the suites under `test/`; the linter keeps it out of every other package. | none | implements `Clock`, `ChainClient` for tests |

Two notes on the layering. Dependencies point downward: `core` imports nothing of ours, and every other package may
import `core`, `store` and the pure library `ccip`. Packages at the same level do not import each other; they meet
through `core` interfaces and are connected in `cmd/sentinel`, which is what `go list` shows for the non-test files.
The one package that imports its peers is `internal/config`, because it fills their configuration structs.

Two differences from the specification's table, found while checking it against the code: the table has no row for
`internal/buildinfo`, and it lists a `bench/` directory that does not exist yet (the benchmark is planned in the
README).

## The process model

There is one binary, `sentinel`, with the subcommands `version`, `migrate up|status`, `config check`, `run`,
`decode retry` and `live-check`, a read-only check against the configured endpoints that needs no database
([live-check.md](live-check.md)). `chain inspect` and `chain resume` are accepted by the command line and answer that
the operation is not available yet ([4](spec/ARCHITECTURE.md#4-process-model),
[ADR 0011](adr/0011-one-binary-with-roles.md)).

`sentinel run --config FILE --roles indexer,alerts,api` starts the roles named (all three by default). The roles are
three kinds of work with different needs: indexing is bound by RPC budgets and database writes, alerting needs one
evaluator, serving is stateless and bound by reads.

**At start**, in this order: the configuration is loaded and validated; the database is opened and the schema version
is checked, and the process refuses to start if a migration the binary embeds has not been applied or the database is
ahead of the binary (it never applies migrations itself); metrics are registered; the roles are built; the listener
opens; a process with the `indexer` role writes the configured chains into `chains`, refusing a changed chain identity
or finality policy unless `--accept-chain-change` is given; then the roles start.

**At stop**, on SIGINT or SIGTERM: one root context is cancelled, every role returns and is joined, each lease is
released so that another process can take over at once (a release that fails is left to expire), the event streams of
connected clients are closed, and the listener is given five seconds to finish the requests in flight. The process
exits 0 when all of that succeeded; if the listener could not finish in time its connections are closed and the exit
status is not 0. A second signal, or fifteen seconds without completion, ends the process with status 1. A role that
ends with an error other than a lost lease is started again after a growing pause and counted in
`sentinel_role_restarts_total`; a panic is not recovered
([4 Process model](spec/ARCHITECTURE.md#4-process-model)).

**Two processes side by side.** Take two processes with all three roles, `A` and `B`, and one chain, `X`.

| Work | Process A | Process B |
|---|---|---|
| Chain X: engine, reconciler, registry, enrichment | works: it holds the lease `ingest/<chain id of X>` and renews it | waits: it tries to acquire the lease every `StandbyInterval` and fails with `ErrLeaseHeld` |
| Alert evaluator | works: it holds `alerts/evaluator` | waits |
| Retention job | works: it holds `maintenance/retention` | waits |
| Alert delivery workers | work: they claim outbox rows with `FOR UPDATE SKIP LOCKED` | work as well; no lease, so the two compete for rows |
| HTTP API, event stream | work | work as well; each has its own `LISTEN` connection |

If A stops cleanly it releases its leases and B acquires them at its next attempt, each under a higher fencing token;
attempts come one `StandbyInterval` apart, give or take a tenth (the interval is jittered). If A is killed, its leases
expire and B takes them over. If A stalls and then continues, its next write fails
`CheckFence` because the token on the lease row has moved on ([9.1 Leases and fencing](spec/ARCHITECTURE.md#91-leases-and-fencing),
[ADR 0006](adr/0006-leases-with-fencing-tokens.md)). The lease name per chain is `ingest/<chain id>`; the chains are
divided among processes by whichever acquires each lease first.

## The guarantees, and what provides each

One row per pattern of [18 Patterns and where they live](spec/ARCHITECTURE.md#18-patterns-and-where-they-live). The
mechanism column names the code path that was read to write the row.

| Pattern | The guarantee | Mechanism | Package | Decision | Spec |
|---|---|---|---|---|---|
| At-least-once delivery | A range of blocks is read again until its result has been committed, and an alert is delivered again until its delivery is acknowledged. | The cursor's `next_block` moves in the same transaction that stores the range (`Engine.writeRange`). An outbox row is claimed with a lock that expires (`locked_until`); a row that is not acknowledged becomes due again (`Outbox.Claim`). | `ingest`, `coord` | [0004](adr/0004-head-ingestion-rollback-and-finality-reconciliation.md), [0007](adr/0007-transactional-outbox-for-alerts.md) | [7.3](spec/ARCHITECTURE.md#73-the-write-transaction), [9.2](spec/ARCHITECTURE.md#92-outbox) |
| Idempotency and de-duplication | Storing the same log, the same event or the same alert twice leaves one row. | `raw_logs` primary key `(chain_id, block_hash, log_index)` with `ON CONFLICT` (`Engine.insertRawLogsFrom`); event rows keyed the same way; outbox `UNIQUE (topic, dedup_key)` with `ON CONFLICT DO NOTHING` (`Outbox.Enqueue`); the `Idempotency-Key` header on a webhook (`alert/delivery`). | `ingest`, `lifecycle`, `coord`, `alert/delivery` | [0002](adr/0002-raw-log-identity-and-marking.md), [0014](adr/0014-event-rows-and-folded-summary.md), [0007](adr/0007-transactional-outbox-for-alerts.md) | [7.3](spec/ARCHITECTURE.md#73-the-write-transaction), [22.1](spec/ARCHITECTURE.md#221-event-rows), [26](spec/ARCHITECTURE.md#26-alert-delivery) |
| Transactional outbox | An alert is queued if and only if the incident change that caused it committed. | `incident.Store.Open` (for a new incident and for a rise in severity) and `Resolve` call `Outbox.Enqueue` with the caller's transaction, so the incident row and the outbox row commit together. A refresh that does not raise the severity queues nothing. | `incident`, `coord` | [0007](adr/0007-transactional-outbox-for-alerts.md), [0020](adr/0020-two-stage-alert-delivery.md) | [9.2](spec/ARCHITECTURE.md#92-outbox), [9.3](spec/ARCHITECTURE.md#93-incidents) |
| Bounded parallelism | Concurrent work is capped at each shared resource. | A concurrency limit per provider (`provider.acquireConcurrency`); the size of the database pool (`database.maxConns`, `store.Open`). The back-fill workers that `ingest.backfillWorkers` configures are not merged, so no worker count bounds back-fill yet. | `rpc`, `store` | [0012](adr/0012-bounded-workers-and-back-pressure.md) | [7.6](spec/ARCHITECTURE.md#76-bounded-work-and-back-pressure) |
| Back-pressure | A slow provider or a slow database slows the readers down; nothing queues without bound. | The live stream reads its next range only after the previous one has committed (`Engine` loop); the span of a read shrinks when a provider refuses it and grows again by one eighth (`spanState`); readers wait on the provider's rate limit and concurrency limit. | `ingest`, `rpc` | [0012](adr/0012-bounded-workers-and-back-pressure.md) | [7.6](spec/ARCHITECTURE.md#76-bounded-work-and-back-pressure) |
| Rate limiting | No provider is sent requests faster than its configured rate over time; a configured burst may go out at once. | A token bucket per provider with a rate and a burst (the `tokens`, `rate` and `burst` fields of `provider` in `internal/rpc`). | `rpc` | [0008](adr/0008-rpc-provider-pool.md) | [5.2](spec/ARCHITECTURE.md#52-provider-pool) |
| Exponential backoff with jitter | Retries from several chains and processes do not arrive together. | The delay is drawn evenly from `[0, min(max, base * 2^n)]`: RPC retries (`Pool.retryDelay`), engine retries (constants `retryBaseBackoff` 200 ms and `retryMaxBackoff` 10 s in `internal/ingest`), alert redelivery (`delivery.BaseBackoff`, `MaxBackoff`). | `rpc`, `ingest`, `alert/delivery` | [0008](adr/0008-rpc-provider-pool.md), [0007](adr/0007-transactional-outbox-for-alerts.md) | [5.2](spec/ARCHITECTURE.md#52-provider-pool), [7.3](spec/ARCHITECTURE.md#73-the-write-transaction), [26](spec/ARCHITECTURE.md#26-alert-delivery) |
| Circuit breaker | A provider that keeps failing stops receiving requests until it has recovered. | After `FailureThreshold` consecutive failures the provider's circuit opens and is probed again later (`provider.openCircuitLocked`); its state is stored in `provider_status` and exported as `sentinel_rpc_circuit_state`. | `rpc` | [0008](adr/0008-rpc-provider-pool.md) | [5.2](spec/ARCHITECTURE.md#52-provider-pool) |
| Leases and fencing tokens | At most one process writes for a chain, and a holder that stalled and was replaced cannot write. | `Leases.Acquire` and `Renew` give liveness. `Leases.CheckFence` reads the lease row `FOR SHARE` and compares holder and token; it is the first statement of every protected transaction in `ingest`, `registry`, `alert`, `lifecycle` (enrichment) and `maintenance`. | `coord` | [0006](adr/0006-leases-with-fencing-tokens.md) | [9.1](spec/ARCHITECTURE.md#91-leases-and-fencing) |
| Chain-specific finality policy | What counts as final is decided per chain, by a tag or by a depth. | `core.FinalityPolicy` is stored in `chains` (`finality_mode`, `finality_depth`, `finality_tag_offset`, `safe_tag`) and applied by `chain.View.Observe`; presets live in `internal/config`. | `chain`, `config` | [0004](adr/0004-head-ingestion-rollback-and-finality-reconciliation.md) | [6.1](spec/ARCHITECTURE.md#61-finality-policy), [24](spec/ARCHITECTURE.md#24-finality-per-chain) |
| Ordering and reconciliation | The state of a message does not depend on the order in which two chains were read, and a wrong read of a final range is repaired. | `lifecycle.Fold` is a pure function of the message's event rows; summaries are written under row locks taken in message id order (`Projector.Project`). The reconciler reads final ranges again, through another provider where one is configured, and repairs only what two reads confirm (`ingest` reconciliation); with a single provider both reads are that provider's. | `lifecycle`, `ingest` | [0014](adr/0014-event-rows-and-folded-summary.md), [0004](adr/0004-head-ingestion-rollback-and-finality-reconciliation.md), [0022](adr/0022-message-state-from-evidence.md) | [22.5](spec/ARCHITECTURE.md#225-why-the-summary-does-not-depend-on-the-order-of-arrival), [8](spec/ARCHITECTURE.md#8-finality-reconciliation) |
| Recovery from partial failure | Each chain, provider and process fails independently, and a restart continues from stored state. | One engine and one lease per chain; a failed role restarts without stopping the others (`roleSupervisor.run`); a crash rolls the open transaction back and the range is read again. The integration suite in `test/integration` kills and restarts the built binary against a scripted chain. | `cmd/sentinel`, `ingest` | [0004](adr/0004-head-ingestion-rollback-and-finality-reconciliation.md), [0005](adr/0005-projection-inside-ingestion-transaction.md), [0012](adr/0012-bounded-workers-and-back-pressure.md) | [11](spec/ARCHITECTURE.md#11-failure-model), [4](spec/ARCHITECTURE.md#4-process-model) |

The scenarios behind the last row, one by one, are in [failure-scenarios.md](failure-scenarios.md).

The specification also lists what is left out on purpose: a message broker, distributed consensus, and exactly-once
delivery to external systems ([18](spec/ARCHITECTURE.md#18-patterns-and-where-they-live)).

## Time and determinism

Code that reads the time, waits or schedules does so through `core.Clock` (`Now`, `Sleep`, `NewTimer`). The deadline of
a single request or database call is the exception: it comes from `context.WithTimeout`. Production code is given
`core.SystemClock`; a test is given the fake clock from `internal/testkit` and advances it by hand. The linter forbids
`time.Now`, `time.Since`, `time.Sleep`, `time.After`, timers and tickers in `internal/`, except in
`internal/core/clock.go`; `cmd/` is exempt. Jitter comes from an injected, seedable random source. Every timestamp the
service stores is supplied by the application clock, never by `now()`; the one exception is
`schema_migrations.applied_at`, which the migration runner leaves to PostgreSQL
([12 Time](spec/ARCHITECTURE.md#12-time), [ADR 0010](adr/0010-injected-clock-and-deterministic-tests.md)).

The consequence is that a package test does not sleep: a test that needs a lease to expire moves the fake clock past
the expiry. The suites that start the built binary or a development node (`test/integration`, `test/e2e`) run on the
real clock and wait for a condition with a deadline. Tests use listeners on port 0 and a database of their own, and
seed their randomness; `make verify` runs the package tests with the race detector and in shuffled order. Block times
are a second kind of clock, one per chain, and the service does not own them; the specification says which clock each
comparison uses.

## Observability of the service itself

Prometheus metrics are registered by the package that owns the thing measured, on one registry that `cmd/sentinel`
passes in. Labels are bounded: a chain name, never a URL, hash or address ([16 Metrics](spec/ARCHITECTURE.md#16-metrics),
[30 Protocol metrics](spec/ARCHITECTURE.md#30-protocol-metrics)).

| Prefix | What it tells an operator |
|---|---|
| `sentinel_build_info` | Which version and commit each process runs. |
| `sentinel_rpc_` | Per provider: request outcomes and latency, retries, rate-limit waits, circuit state, head block, health, methods marked unavailable. |
| `sentinel_chain_` | Per chain: head, safe, finalized and verified block, head timestamp and status, read from `chain_state` on each scrape, so every process reports the committed values. Reorganisation count and depth and finality violations are counted by the process that observes the chain and exported by that process only. |
| `sentinel_ingest_` | Position, lag in blocks and seconds, batches and logs read, fetch and write time, range span, orphaned logs, back-fill blocks remaining. |
| `sentinel_reconcile_` | Reconciliation runs by outcome, and logs found missing or extra. |
| `sentinel_lease_`, `sentinel_fenced_writes_total`, `sentinel_role_restarts_total` | Which process holds which lease, hand-overs and losses, writes refused by a fence, role restarts. |
| `sentinel_outbox_` | Alerts waiting, the age of the oldest, delivered, retried and buried. |
| `sentinel_incidents_open` | Open incidents by kind and severity. |
| `sentinel_retention_` | Rows deleted and retention errors per table. |
| `sentinel_db_pool_` | Database pool use. |
| `sentinel_ccip_`, `sentinel_lifecycle_`, `sentinel_registry_` | Events and decode failures, projector time and summaries written, contracts on record, and for each side of a lane the conclusions of the lane status rule (`sentinel_lane_side_status`, [30](spec/ARCHITECTURE.md#30-protocol-metrics)). |
| `sentinel_message_`, `sentinel_messages_` | Messages pending by state, execution and finality latency as the process saw it. |
| `sentinel_alert_` | Rule evaluations and their results, delivery attempts. |
| `sentinel_http_`, `sentinel_stream_` | API requests and latency, open event streams, events and resyncs sent. |

The probes are served by every process, for `GET` and `HEAD`. `/healthz` answers 200 while the process runs. `/readyz`
answers 200 only when the database answers and `schema_migrations` holds the version this binary embeds; otherwise 503
with the failing check named. The `/metrics` handler continues past a collector that fails, so a database outage costs
the database-backed series and nothing else. Logs are structured (`log/slog`), as JSON or text and at a level set in
the `log` section of the configuration. Prometheus rules and Grafana dashboards are in `deploy/`.

## Where to read next

- [database.md](database.md): the tables, their keys, indexes and who writes them.
- [message-lifecycle.md](message-lifecycle.md): the states of a message, what each claims, lateness and flags.
- [failure-scenarios.md](failure-scenarios.md): what goes wrong and what the service does and shows.
- [The specification](spec/ARCHITECTURE.md): the contract. Start with
  [4 Process model](spec/ARCHITECTURE.md#4-process-model), [7 Ingestion](spec/ARCHITECTURE.md#7-ingestion) and
  [22 Message projection](spec/ARCHITECTURE.md#22-message-projection).
- [The decision records](adr/README.md): each decision with the alternatives that lost.
- [The README](../README.md): what it does, how to run it locally, and the status of each area.
