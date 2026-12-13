# CCIP Sentinel

[![CI](https://github.com/paulgs9988/ccip-sentinel/actions/workflows/ci.yml/badge.svg)](https://github.com/paulgs9988/ccip-sentinel/actions/workflows/ci.yml)

Independent, self-hosted observability for [Chainlink CCIP](https://docs.chain.link/ccip) cross-chain messages.

CCIP Sentinel reads the public events that the CCIP contracts emit on each chain, reconstructs the lifecycle of every
cross-chain message in PostgreSQL, detects messages that are late, failed or stuck, and serves the result through an
HTTP API, Prometheus metrics, alerts and a web dashboard. It only reads: it never sends a transaction and holds no
keys.

> [!NOTE]
> **Independent project.** CCIP Sentinel is not affiliated with, sponsored by, or endorsed by Chainlink Labs. It uses
> only data that anyone can read from a public chain, and it has no access to CCIP's off-chain systems.

> [!IMPORTANT]
> **Status: in development.** The components of the pipeline are implemented and tested. The command that runs them
> together as one service is in its final fixes and is not on `main` yet. The [status section](#status) says exactly
> what is implemented, what is in progress and what is planned.

## The problem

A cross-chain message does not live in one place. It is sent on one chain and executed on another, minutes or hours
later, by off-chain networks whose work appears on neither chain until it is done. Each chain holds only part of the
record:

- the source chain shows that a message was sent, and nothing about what became of it;
- the destination chain shows what was committed and executed there, and nothing about a message that has not got
  that far;
- neither says whether "not yet" is normal for this lane or the start of an incident.

A team that operates a cross-chain application needs answers that take both halves, joined and judged:

- Where is this message now, and what evidence says so?
- Which messages on this lane are late, and since when?
- Did an execution fail, and can it be retried by hand?
- Is the lane cursed or disabled on chain?
- Is my own view of each chain current and correct enough to raise an alarm at all?

The last question is the hard one. Reading a chain through public JSON-RPC endpoints means rate limits, providers
that lag or disagree with each other, and reorganisations that take back what was read a moment ago. A monitor that
gets this wrong raises false alarms, or silently misses real ones. Most of the engineering in this repository exists
so that what the service reports can be trusted, and so that it says so plainly when it cannot know.

CCIP Sentinel complements the official CCIP Explorer. It runs on your own infrastructure against endpoints you
choose, keeps its own record, and adds alerting, metrics and an API on top of that record.

## What it does

- **Follows each chain.** One ingestion engine per chain applies that chain's own finality rule. Reorganisations
  are detected and rolled back. Final data is read a second time through another provider. If a block that was
  final changes, the chain halts with an incident instead of rewriting history.
- **Reconstructs each message.** `sent`, `source_finalized`, `committed`, then `executed` or `failed`, for CCIP 1.6
  and 2.0. The state is computed from the evidence that is canonical now, so the order in which two chains were read
  never matters, and a reorganisation moves the state back.
- **Says how it knows.** Every reported fact is either *observed* (a log the service read itself, with its block
  recorded) or *inferred* (derived by a named rule, with the rule's inputs recorded). Lateness is never a state. It
  is a flag beside the state, judged against thresholds the operator chose.
- **Detects and alerts.** Delayed and stalled messages, failed executions, commits that were never executed, cursed
  and disabled lanes, stalled heads and stalled finality. Each alert is written to an outbox in the same transaction
  as its incident, and is then delivered at least once, with retries.
- **Exposes the result.** A read-only HTTP API described by an OpenAPI document, an event stream for live updates,
  Prometheus metrics with Grafana dashboards, and a React dashboard.
- **Runs without a network.** A simulator drives purpose-built contracts on two local development chains. Sends,
  commits, executions, failed executions and retries, curses and reorganisations can all be produced on a laptop.

## How it works

The diagram shows the service as it is specified. Every box is implemented and tested as a package today; the
process that runs them together, `sentinel run`, is in progress (see [Status](#status)). The numbers on the arrows
are the steps of one message's life, in the order CCIP produces them.

```mermaid
flowchart TB
  subgraph CH["EVM chains, read over public JSON-RPC"]
    SRC["Source chain<br/>OnRamp"]
    DST["Destination chain<br/>OffRamp"]
  end

  subgraph IDX["indexer role"]
    POOL["Provider pool per chain<br/>rate limits, retries, circuit breakers"]
    REG["Contract discovery<br/>from the Router"]
    ENG["Ingestion engine per chain<br/>finality, rollback, reconciliation"]
    PROJ["Decoders and message projection<br/>CCIP 1.6 and 2.0"]
  end

  DB[("PostgreSQL<br/>raw logs, cursors, messages,<br/>leases, outbox")]

  subgraph AL["alerts role"]
    DET["Detection rules"]
    DEL["Alert delivery"]
  end

  subgraph AP["api role"]
    API["HTTP API and event stream"]
  end

  SRC -- "(1) CCIPMessageSent<br/>(2) finalized block" --> POOL
  DST -- "(3) CommitReportAccepted, 1.6 only<br/>(4) ExecutionStateChanged" --> POOL
  POOL --> REG
  REG -- "contracts to follow" --> ENG
  POOL --> ENG
  ENG --> PROJ
  PROJ -- "one transaction per range of blocks" --> DB
  DB --> DET
  DET -- "incidents and outbox rows" --> DB
  DB --> DEL
  DB --> API
  DEL --> HOOK["Webhooks"]
  API --> UI["Dashboard"]
```

1. **Sent.** The source OnRamp accepts the message and emits `CCIPMessageSent`.
2. **Source finality.** No event marks it. The service infers it from the position of the source chain that it
   recorded, and reports the state as inferred, with the rule and its inputs.
3. **Committed.** On a 1.6 lane the destination OffRamp emits `CommitReportAccepted` with a Merkle root over a range
   of sequence numbers. CCIP 2.0 has no commit on chain. Its verification happens off-chain: the default verifier
   leaves nothing on either chain before execution, and the service reads no signal of any particular verifier, so
   it has no "verified" state and does not invent one.
4. **Executed or failed.** The destination OffRamp emits `ExecutionStateChanged` when it records the outcome of an
   execution, success or failure. An attempt that reverts leaves no event.

Inside the service, an engine reads a range of blocks, and then stores the raw logs, the decoded events, the message
summaries and the chain's cursor in one database transaction. A crash at any instant therefore loses nothing and
duplicates nothing: the range is read again. The alert evaluator reads those tables, opens and closes incidents, and
writes each alert to an outbox in the same transaction as the incident. Delivery workers send what the outbox holds.
PostgreSQL is the only stateful dependency. A lease with a fencing token per chain decides which process ingests
that chain, so several processes can run at once and take over from each other. Run as a service, every process
serves `/metrics` for Prometheus.

The full design is in [docs/spec/ARCHITECTURE.md](docs/spec/ARCHITECTURE.md).

## Protocol scope

What can be observed depends on the contract version, so the service states everything per version. The table
follows the research notes in [docs/research](docs/research/official-docs.md).

| Version | Where it runs | What the service indexes |
|---|---|---|
| CCIP 2.0 | Lanes between two EVM chains | Sends and executions. There is no commit on chain. |
| CCIP 1.6 | Lanes between an EVM chain and a non-EVM chain | The EVM side only: the send, or the commit reports and executions. |
| CCIP 1.5 and earlier | A small and shrinking set of lanes | Not indexed. Such a contract is recorded as unsupported and raises an incident. |

A message has two sides, and the service may index one or both. With both indexed it shows the full lifecycle. With
only the source indexed it follows the message up to source finality, labels the destination as unobserved, and
never calls the message late, because nothing it reads could show the execution. With only the destination indexed,
the message appears when its execution is seen. The local simulator runs both versions with both sides indexed, so
the complete 1.6 path, commit included, can be exercised there.

## Message states

```mermaid
stateDiagram-v2
  direction LR
  [*] --> sent: CCIPMessageSent
  sent --> source_finalized: source finality reached, inferred
  source_finalized --> committed: CommitReportAccepted, 1.6 only
  source_finalized --> executed: execution succeeded, 2.0
  source_finalized --> failed: execution failed, 2.0
  committed --> executed: execution succeeded
  committed --> failed: execution failed
  failed --> executed: a retry succeeded
  executed --> [*]
```

| State | Means | Evidence | Kind |
|---|---|---|---|
| `sent` | The source OnRamp accepted the message. | A canonical `CCIPMessageSent`. | observed |
| `source_finalized` | The source-side condition the message asked for has been reached: the earliest moment at which CCIP may act on it. | The position of the source chain. | inferred |
| `committed` | The destination OffRamp accepted a commit report whose range covers the message (1.6). | A canonical commit root covering it. | observed |
| `failed` | The destination OffRamp recorded a failed execution, and no successful one has been seen. | `ExecutionStateChanged` with a failure. | observed |
| `executed` | Execution succeeded on the destination. | `ExecutionStateChanged` with a success. | observed |
| `orphaned` | Every event of the message was seen only on blocks that are no longer canonical. | No canonical event remains. | observed |

The state is the highest one that has evidence. The diagram shows the forward path. A reorganisation can take
evidence away, and the state then falls back to what the remaining evidence supports. A message whose send was never
seen (its source chain is not indexed) appears directly as `executed` or `failed`.

[docs/message-lifecycle.md](docs/message-lifecycle.md) has the complete table of transitions, a sequence diagram, a
worked example, and what each state does and does not claim.

## What it detects

| Rule | Scope | Fires when | Severity |
|---|---|---|---|
| `messages_delayed` | lane | a message is not executed within the lane's `delayedAfter` (default 15 minutes) of becoming ready | warning; critical once one is stalled (default 2 hours) |
| `executions_failed` | lane | a recorded failed execution has stood for longer than the lane's threshold without a successful retry | warning |
| `commit_unexecuted` | destination chain and source | sequence numbers covered by an accepted commit report still have no execution attempt after the allowed time (1.6) | warning |
| `finality_stalled` | chain | the finalized block falls further behind the head than the chain's threshold | critical |
| `head_stalled` | chain | the newest recorded head is older than the chain's threshold | warning |
| `lane_cursed` | lane or chain | the lane is cursed on chain on either side, or a chain is cursed globally | critical |
| `lane_disabled` | lane | the lane is disabled on chain on either side | info |

A message is judged late only as far as the service has actually read the destination chain. When it cannot judge,
for example because the destination is not indexed or is still catching up, it gives that reason instead of a
verdict. The thresholds are an operator's choice, not a protocol guarantee: CCIP promises no execution time.

[docs/failure-scenarios.md](docs/failure-scenarios.md) describes each scenario, and also how the service itself
behaves when a provider fails or lies, a chain reorganises, the database goes away, or the process is killed.

## Status

"Implemented" means the code is on `main` with tests that run in CI on every push. "In progress" means written and
under test, not merged. "Planned" means not started or not yet verified.

### Implemented

| Area | What is there | Where |
|---|---|---|
| Chain access | JSON-RPC client and provider pool: token-bucket rate limits, retries with backoff and jitter, circuit breakers, sticky pinning, per-provider history floors | `internal/rpc` |
| Following a chain | Finality policy per chain (finality tag or depth), block window, detection of reorganisations | `internal/chain` |
| Ingestion | Range reads anchored to block hashes; logs, derived state and cursor in one transaction; rollback above the finalized block; halt on a finality violation | `internal/ingest` |
| Finality reconciliation | Final ranges are read again through a second provider; a provider that contradicts the record is set aside | `internal/ingest` |
| Coordination | Leases with fencing tokens, transactional outbox | `internal/coord` |
| Contract discovery | OnRamps and OffRamps found from the Router; lane status (cursed, disabled) through view calls | `internal/registry` |
| Decoding | CCIP 1.6 and 2.0 events, checked against real transactions kept as fixtures; quarantine for logs that do not decode | `internal/ccip`, `fixtures/golden` |
| Message lifecycle | Event rows, and the message summary and state computed from canonical evidence | `internal/lifecycle` |
| Detection and alerting | The seven rules above, incidents, delivery to webhooks through the outbox with idempotency keys | `internal/alert`, `internal/incident` |
| HTTP API | Read-only API and event stream, described in `api/openapi.yaml` | `internal/api` |
| Dashboard | Overview, message explorer and detail, lanes, latency, chains, providers, sync, reorganisations, alert rules, incidents; tested against the API's schema | `web/` |
| Local simulation | Solidity harness contracts and a simulator that drives them on two local chains. CI runs the simulator's scenarios against real local nodes; they do not involve the service yet | `contracts/`, `internal/sim`, `cmd/simulator` |
| Monitoring assets | Prometheus alert rules and five Grafana dashboards, checked by a test against the metric names of the specification | `deploy/` |
| Chain presets | Ethereum, Arbitrum One, Base, OP Mainnet, Polygon PoS, Avalanche C-Chain, BNB Smart Chain; Sepolia testnets and Fuji; local development chains | `internal/config` |

### In progress

- **`sentinel run`**: the single binary that starts the `indexer`, `alerts` and `api` roles, with leases, start-up
  checks and a clean stop. Until it is merged, the components above run in their test suites, not as one service.
- **Back-fill of history**, and the operator commands that inspect and resume a halted chain.

### Planned

- A fault-injection suite that runs the built binary against a scripted chain and PostgreSQL: crashes, provider
  faults, reorganisations, lease hand-over.
- A benchmark with its raw results committed.
- A check of live mode against public endpoints. The decoders are already tested against real mainnet transactions;
  the whole service has not yet been run against a live network.
- The Docker Compose stack in `deploy/`, verified end to end.
- The dashboard verified against the running service.
- More documentation: database schema, threat model, API guide, benchmark results.

## Running the checks

Requirements: Go 1.26 (the toolchain pinned in `go.mod` is fetched automatically), Node 22, Docker for the test
database, and [Foundry](https://getfoundry.sh) for the contract and end-to-end tests.

```bash
make test-db-up       # PostgreSQL 17 for the tests, in memory, on 127.0.0.1:55432
make verify           # format check, vet, lint, build, package tests with the race detector
make web-verify       # dashboard: generated API types, lint, type check, tests, build
make contracts-test   # Foundry tests of the harness contracts
make e2e              # the simulator's scenarios on two local development chains
```

CI runs the same targets against its own PostgreSQL service. `make help` lists the rest. The test suites use local
services only; anything that touches a public network is a separate, opt-in command.

## Design decisions

Each decision has a record in [docs/adr](docs/adr/README.md) that states the alternatives and the trade-off.

- PostgreSQL is the only stateful dependency: no message broker, no consensus service
  ([0001](docs/adr/0001-postgresql-only-stateful-dependency.md)).
- Raw logs, derived state and the cursor commit together, which makes at-least-once reading safe
  ([0005](docs/adr/0005-projection-inside-ingestion-transaction.md)).
- Rollback at the head, a halt at finality, and a second read of final data
  ([0004](docs/adr/0004-head-ingestion-rollback-and-finality-reconciliation.md),
  [0013](docs/adr/0013-halting-and-resuming-a-chain.md)).
- Leases with fencing tokens, so that a stalled process cannot write after another took over
  ([0006](docs/adr/0006-leases-with-fencing-tokens.md)).
- A transactional outbox and two-stage delivery for alerts
  ([0007](docs/adr/0007-transactional-outbox-for-alerts.md), [0020](docs/adr/0020-two-stage-alert-delivery.md)).
- A message's state is computed from evidence, not accumulated from transitions
  ([0022](docs/adr/0022-message-state-from-evidence.md)); lateness is judged when the data is read
  ([0017](docs/adr/0017-lateness-judged-when-read.md)).
- A minimal JSON-RPC client instead of a full node library, and an injected clock so that every test is
  deterministic ([0009](docs/adr/0009-minimal-json-rpc-client.md),
  [0010](docs/adr/0010-injected-clock-and-deterministic-tests.md)).

## Repository layout

```text
api/             OpenAPI description of the HTTP API
cmd/sentinel/    the service binary
cmd/simulator/   drives the harness contracts on local development chains
config/          example configuration
contracts/       Solidity harness contracts for local chains (Foundry)
db/migrations/   PostgreSQL schema
deploy/          Docker Compose stack, Prometheus rules, Grafana dashboards
docs/spec/       the architecture specification
docs/adr/        architectural decision records
docs/research/   notes on the protocol, with their sources
fixtures/golden/ real CCIP transactions used as decoder fixtures
internal/        the Go packages listed under Status
test/            end-to-end scenarios
tools/fixtures/  scripts that build and verify the fixtures
web/             the React dashboard
```

## Limits

- The service sees only what is public on chain. It can show that a message is late, not why the off-chain networks
  have not acted.
- CCIP 2.0 verification is not observed. The service reads no signal of any verifier, so there is no "verified"
  state.
- EVM chains only. On a lane to a non-EVM chain, only the EVM side is read.
- CCIP 1.5 and earlier are not indexed.
- The harness contracts in `contracts/` are stand-ins written for this repository. They produce the events the
  service reads; they are not Chainlink contracts and do not validate the behaviour of the live protocol.

## Documentation

- [Message lifecycle](docs/message-lifecycle.md): states, evidence, transitions, lateness flags.
- [Failure scenarios](docs/failure-scenarios.md): what can go wrong and what the service does.
- [Architecture specification](docs/spec/ARCHITECTURE.md): the complete design.
- [Decision records](docs/adr/README.md).
- [Protocol research notes](docs/research/), with sources.
- [HTTP API](api/openapi.yaml).
- [Harness contracts](contracts/README.md) and [golden fixtures](fixtures/golden/README.md).
