# Known limitations and future improvements

This document is for an engineer who is deciding whether to rely on CCIP Sentinel, or looking for what to build next.
It says what the service does not do by design, what has not been verified yet, and where what exists falls short. The
contract is [the specification](spec/ARCHITECTURE.md); section numbers in link text refer to it. Faults and the
service's answer to them are in [failure scenarios](failure-scenarios.md), and security gaps are in the
[threat model](threat-model.md#5-not-addressed).

## 1. What it is not, by design

| It is not | What that means | Where it is stated |
|---|---|---|
| A participant in CCIP | It reads public chain data over JSON-RPC. It sends no transaction and holds no keys. The traffic simulator does send transactions, to local development nodes only, and is a separate command. | [1](spec/ARCHITECTURE.md#1-scope), [32.2](spec/ARCHITECTURE.md#322-the-simulator), [threat model, section 1](threat-model.md#1-scope-and-assumptions) |
| A monitor of every chain | EVM chains only. On a lane to a non-EVM chain only the EVM side is read, and a message whose destination is not indexed is never called late. | [19](spec/ARCHITECTURE.md#19-protocol-scope) |
| A monitor of every contract version | It decodes the events of CCIP 1.6 and 2.0. A ramp of 1.5 or earlier is recorded as unsupported and is not indexed. | [19](spec/ARCHITECTURE.md#19-protocol-scope), [20](spec/ARCHITECTURE.md#20-decoding), [21.1](spec/ARCHITECTURE.md#211-discovery), `internal/registry`, `internal/ccip` |
| A view of the off-chain networks | It sees events, not the work between them. It can say that a message is late and since when, not why. CCIP 2.0 verification is not observed. | [1](spec/ARCHITECTURE.md#1-scope), [19](spec/ARCHITECTURE.md#19-protocol-scope) |
| A measure of a protocol guarantee | The lateness thresholds are the operator's settings. CCIP promises no execution time. | [25.1](spec/ARCHITECTURE.md#251-what-late-means) |
| A Chainlink product | It is not affiliated with Chainlink Labs and uses none of its internal systems. | [README](../README.md) |

## 2. Not verified yet

The [status section of the README](../README.md#status) lists what is in progress or planned. This is that list.

| Item | State | What would count as verified |
|---|---|---|
| End-to-end scenarios of the whole service on two local chains | In progress | Each message lifecycle driven through the harness contracts and read back through the API, with its timeline and latencies |
| The benchmark harness and the script that renders its results | In progress; no results exist | The harness merged and able to render its results |
| The rest of the fault-injection suite: overlapping back-fill and live ranges, and an operator's rewind | Planned | Both scenarios in the suite and passing |
| The fault-injection run with 100,000 events | The opt-in test exists (`SENTINEL_TEST_PLANS=1`); it has not been run | A recorded run that passes |
| Benchmark results | Planned | A run on an idle machine, with its raw output committed |
| The whole service against a live network | Planned. `sentinel live-check` has read two networks ([record](live-check.md)); `sentinel run` has followed none | `sentinel run` following a public network |
| The Docker Compose stack in `deploy/` | Planned | The stack verified end to end |
| The dashboard against the running service in a browser | Planned. Its tests run against the API's schema | The dashboard checked in a browser against a running service |

## 3. Known limitations of what exists

### Providers and chain data

| What happens | What the operator can do | Where |
|---|---|---|
| `config/live.example.yaml` names one keyless public endpoint per chain and one optional private one. With only the public one there is no second provider for final ranges or for a block that contradicts the record, and the rates set for the public endpoints are low local limits. | Set `ETHEREUM_RPC_URL` and `BSC_RPC_URL`, or configure independently operated providers. | [8](spec/ARCHITECTURE.md#8-finality-reconciliation), `config/live.example.yaml` |
| A provider that repeats a log within one answer has the whole answer refused. A chain whose only provider does this does not advance. | Configure a second provider. | [5.1](spec/ARCHITECTURE.md#51-anchored-range-reads), [11](spec/ARCHITECTURE.md#11-failure-model) |
| With one or two providers, an invented log can survive the check of final ranges. | Three independent providers. | [threat model 4.1](threat-model.md#41-rpc-providers-and-chains) |
| Providers that share one faulty upstream cannot be told apart. | Choose independently operated providers. | [threat model 4.1](threat-model.md#41-rpc-providers-and-chains) |
| Contract calls (discovery, confirmation, lane status) have no second provider. | Use a provider you trust for calls; nothing in the service checks them. | [threat model 4.1](threat-model.md#41-rpc-providers-and-chains), `internal/registry` |
| Block times are believed as a provider gives them, and lag, lateness and latency are computed from them. | Watch latency figures that make no sense; use providers you trust. | [threat model 4.1](threat-model.md#41-rpc-providers-and-chains) |
| An OffRamp that the Router named and removed again between two reads of its list is never discovered, and neither is an execution on it. | Lower `registry.statusInterval` to narrow the window. It cannot be closed. | [21.1](spec/ARCHITECTURE.md#211-discovery), [25.1](spec/ARCHITECTURE.md#251-what-late-means) |
| After a reorganisation has been recorded, a provider that still serves the abandoned blocks can answer the read of the Router's list from them. That record stands until the next read, and it matters only if the list differs between the two forks. | Nothing; the next read replaces it, at most `registry.statusInterval` later. | [21.1](spec/ARCHITECTURE.md#211-discovery) |
| Lane status (enabled, cursed) is read only for a pair whose remote chain is configured too. Pairs with other chains are listed without a status, because reading it for every lane of a large chain would cost hundreds of calls a minute. | Configure the remote chain if the lane matters. | [21.3](spec/ARCHITECTURE.md#213-lane-status) |

### History and ingestion

| What happens | What the operator can do | Where |
|---|---|---|
| The configured start applies only when a chain has no cursor yet. History is scheduled when the live stream finds itself far behind the finalized block (at the first start or after a long stop) and when a contract joins the log filter. The specification also names "an operator asks for history", and `Engine.RequestHistory` exists, but no command calls it. | Choose the start before the first run. There is no supported way to ask for older history afterwards. | [7.1](spec/ARCHITECTURE.md#71-streams-and-cursors), [7.5](spec/ARCHITECTURE.md#75-filters), `internal/ingest/cursor.go` |
| Logs of a newly followed address in blocks that are not yet final are picked up only when those blocks become final. | Wait one finality delay after the filter changes. | [7.5](spec/ARCHITECTURE.md#75-filters) |
| Ramps of CCIP 1.5 and earlier are not indexed and open no incident, so messages through them are not seen. The [live check of 27 December 2026](live-check.md#limits) counted the lanes this left out on two networks. | Check the `supported=false` lines of `sentinel live-check` for the lanes you care about. | [21.1](spec/ARCHITECTURE.md#211-discovery), `internal/registry/store.go` |
| A single block with more matching logs than one transaction can process within its statement timeout halts the stream. | Raise `coord.txStatementTimeout`; the stream resumes at its next retry. | [7.6](spec/ARCHITECTURE.md#76-bounded-work-and-back-pressure) |
| The repair of a final range does not rebuild what was derived from logs of an address that has since left the filter. The stored logs stay. | Nothing; it is a stated limit. | [8](spec/ARCHITECTURE.md#8-finality-reconciliation) |
| Logs stored by a back-fill stream below the verified height were read once. | Nothing; it is a stated limit. | [8](spec/ARCHITECTURE.md#8-finality-reconciliation) |

### Detection

| What happens | What the operator can do | Where |
|---|---|---|
| A message is not judged while the destination is not indexed, not live, still being back-filled or otherwise not visible. It is reported with the reason and never as on time. | Read `assessment.reason`; fix the destination chain. | [25.1](spec/ARCHITECTURE.md#251-what-late-means), [failure scenarios](failure-scenarios.md#messages-the-service-cannot-judge) |
| The message rules look back a bounded time (delayed 7 days, failed 24 hours, committed and unexecuted 7 days by default). An incident whose evidence has aged out is resolved as `expired`, which does not mean the problem ended. | Raise the lookback settings; treat `expired` and `cleared` differently. | [25.3](spec/ARCHITECTURE.md#253-rules), `internal/alert` |
| A rule that reaches its scan limit can answer `unknown`, which leaves incidents as they are. | Raise `alert.scanLimit`. | [failure scenarios](failure-scenarios.md#committed-and-never-executed-16), `internal/alert` |
| `finality_stalled` does not apply under a `depth` finality policy. | Rely on `head_stalled` and the chain metrics for such a chain. | [failure scenarios](failure-scenarios.md#chain-level-conditions) |
| `head_stalled` compares the chain's clock with the service's, so a service clock that runs ahead can open it on every live chain that has head-stall detection enabled (`headStallAfter` above zero). | Keep the host's clock synchronised. | [failure scenarios](failure-scenarios.md#chain-level-conditions) |
| Where the Committee Verifier saw a reorganisation that the service did not record, a message that asked for less than finality can be reported ready earlier than CCIP treats it so, by at most the chain's finality delay. | Nothing; it is a stated limit. | [22.3](spec/ARCHITECTURE.md#223-facts-that-depend-on-how-far-a-chain-has-come) |
| A 2.0 message can require further verifiers, and each decides for itself when it attests. Their rules are not public state, so such a message can be ready here and still be waiting there, and the service cannot tell. | Nothing; it is a stated limit. | [22.3](spec/ARCHITECTURE.md#223-facts-that-depend-on-how-far-a-chain-has-come) |
| A readiness time the service witnessed is exact only to within `lifecycle.maxObservationGap` (30 seconds by default) plus whatever delay the provider has in advancing its finality tags. With a readiness time that was not witnessed, a message is flagged later than it would be with the true one, never earlier. | Nothing; these are stated limits. | [25.1](spec/ARCHITECTURE.md#251-what-late-means) |
| On a destination chain that produces no block, no message becomes late: lateness is asserted only once a block newer than the due time exists. | Watch `head_stalled` and `finality_stalled` for that chain. | [25.1](spec/ARCHITECTURE.md#251-what-late-means), [25.3](spec/ARCHITECTURE.md#253-rules) |
| A false "late" remains possible in two cases: a source chain whose head stood still before the message was recorded ready, together with a step forward of the service's clock by about the threshold between the two readings; or chain clocks that disagree by about the threshold. | Keep the host's clock synchronised. | [25.1](spec/ARCHITECTURE.md#251-what-late-means), [12](spec/ARCHITECTURE.md#12-time) |
| Up to `registry.statusInterval` passes between a block and the next read of the Router's list, so a lateness flag can appear that much later than the thresholds alone would have it. | Lower the interval if that delay matters. | [25.1](spec/ARCHITECTURE.md#251-what-late-means) |

### Operator commands

| What happens | What the operator can do | Where |
|---|---|---|
| `chain resume --rewind-to` compares only the highest stored block at or below the rewind block with the provider. Blocks further down are the operator's statement. | Choose the block from `chain inspect`, run against a second provider too. | [7.7](spec/ARCHITECTURE.md#77-status-halting-and-resuming), `internal/ingest/operator.go` |
| `chain inspect` and `chain resume --rewind-to` each ask one provider and do not compare providers. A resume without a rewind asks none and does not check that the cause of the halt is gone. | Use `--provider` to ask another one; expect the chain to halt again if the record still contradicts it. | [A chain halts and resumes](failure-scenarios.md#a-chain-halts-and-resumes) |
| No test checks, through the command, what `decode retry` does to quarantined logs. | Watch `sentinel_ccip_quarantined_logs` after running it. | [How this is tested today](failure-scenarios.md#part-3-how-this-is-tested-today), `cmd/sentinel/commands.go` |

### API and dashboard

| What happens | What the operator can do | Where |
|---|---|---|
| The listener has no authentication, TLS or rate limit. | Keep it on loopback or put a proxy in front. | [threat model, section 5](threat-model.md#5-not-addressed) |
| The text of the error that halted a chain reaches API callers and alert receivers. | Restrict who can read the API and the alerts. | [threat model, section 5](threat-model.md#5-not-addressed) |
| With `http.staticDir` set, `GET /api` (no trailing slash) is answered with the dashboard's page, not with an API error. | Clients should use paths below `/api/v1/`. | `processHandler` in `cmd/sentinel/run.go`; test `TestProcessHandlerReservesEveryAPISlashPath` |
| All roles of one process share one database pool, so heavy API load can delay ingestion and alerts. | Run the `api` role in its own process (`--roles api`). | [threat model 4.3](threat-model.md#43-http-api-callers) |
| The dashboard is tested against the API's schema, not against the running service in a browser. | Check it yourself before relying on it. | [README status](../README.md#status), `web/` |

### Database and operations

| What happens | What the operator can do | Where |
|---|---|---|
| Canonical data is never pruned and the database has no size limit. Retention covers delivered outbox rows and matching reconciliation runs (7 days), and non-canonical logs and event rows (30 days). | Watch disk space. | [9.4](spec/ARCHITECTURE.md#94-retention), `internal/maintenance` |
| The retention delete of delivered outbox rows selects by `delivered_at`, which no index covers. | Watch the cost on a large `outbox`; an index needs a migration. | [database: outbox](database.md#outbox), `PruneOutbox` in `internal/coord/outbox.go` |
| Three indexes have no reader in the code: `raw_logs_tx`, `commit_roots_time` and `messages_commit_tx`. They cost space and write time. | Nothing without a migration. | [database](database.md), `db/migrations` |
| The service needs one PostgreSQL server, and the repository ships no replica or failover setup. While the database is unreachable, ingestion stops and `/readyz` answers `503`. | Run PostgreSQL with your own backup and failover. | [The database is unavailable](failure-scenarios.md#the-database-is-unavailable) |
| An error from the database driver can carry the user, database, host and port of the connection, though not the password, into a command's error text on stderr and into the log. For a refused connection, `sentinel migrate up` and `sentinel run` print all four. | Treat logs and command output as sensitive. | `Open` and `Classify` in `internal/store/store.go`, `cmd/sentinel/main.go` |
| An alert that has been buried after its attempts is kept but not sent again. | Watch `sentinel_outbox_buried_total`. | [9.2](spec/ARCHITECTURE.md#92-outbox) |
| `deploy/compose.yaml` has no service for `sentinel` itself: it starts PostgreSQL, a migration, Prometheus and Grafana, and Prometheus scrapes a `sentinel:8080` that the file does not define. The container image holds the binary and not the dashboard. | Run the service yourself; do not treat the file as a deployment. | `deploy/compose.yaml`, `deploy/prometheus/prometheus.yml`, `Dockerfile` |

### Tests and tooling

| What happens | What the operator can do | Where |
|---|---|---|
| The local simulator drives harness contracts that emit the real event shapes. They are not the CCIP contracts and reproduce none of their checks or off-chain behaviour. | Do not read a green local run as evidence about the live protocol. | [32.1](spec/ARCHITECTURE.md#321-contracts), [ADR 0021](adr/0021-local-harness-with-project-contracts.md) |
| A test run that is killed can leave its database (`sentinel_t_...`) on the test server, because it is dropped by the test's cleanup. | With the default test container, `make test-db-down` removes it and everything in it. Databases left on another server (`SENTINEL_TEST_DATABASE_URL`) have to be dropped there. | `internal/testkit/database.go` |
| The run of the fault-injection suite with 100,000 events is opt-in and has not been run. | See [development](development.md#opt-in-large-tests). | [README status](../README.md#status) |
| In `make verify`, fuzz targets run on their seed corpus only. | Run `go test -fuzz` on a target yourself. | [threat model 4.1](threat-model.md#41-rpc-providers-and-chains) |
| The dashboard's npm packages are not scanned for vulnerabilities by any make target. | Scan them yourself. | [threat model 4.7](threat-model.md#47-build-and-supply-chain) |

## 4. Future improvements

These are ideas, each tied to a limitation above. They are not commitments and have no dates.

| Idea | Addresses |
|---|---|
| A command that asks for history, on top of `Engine.RequestHistory` | History is scheduled only at a start, after a stop and when the filter grows |
| A second provider for contract calls | Discovery and lane status trust one provider |
| A comparison of providers in `chain inspect` and `chain resume` | The operator commands ask one provider |
| Authentication, TLS and rate limits in front of, or in, the listener | The open listener |
| Retention for canonical data, and an index for the delivered-row delete | A database that only grows |
| A `sentinel` service and the dashboard in the Compose stack | The stack does not run the service |
| A test of `decode retry` that checks the quarantined logs | The untested effect of the command |
| Chains that are not EVM | Only the EVM side of a lane is read |
