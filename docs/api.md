# The HTTP API of CCIP Sentinel
Base path `/api/v1` · read-only · no authentication · contract: [`api/openapi.yaml`](../api/openapi.yaml)

The API serves what the service has read from public chain data and what it concluded from it. The dashboard is built
on it, and scripts and other monitoring can use it in the same way. It is served by the `api` role of `sentinel run`
([section 4](spec/ARCHITECTURE.md#4-process-model)). There is no version in the path beyond the `/api/v1` prefix.

This document is a guide. `api/openapi.yaml` is the contract for paths, parameters and schemas, and
[section 28](spec/ARCHITECTURE.md#28-the-http-api) says what the values mean. The
[status table of the README](../README.md#status) says what is implemented today.

Two companion documents are not repeated here: [the life of a message](message-lifecycle.md) (states and flags) and
[failure scenarios](failure-scenarios.md). Who may reach the API, and what it exposes, is in the
[threat model](threat-model.md).

## 1. Running it locally

```bash
make test-db-up
make demo
```

`make demo` serves the API on `http://127.0.0.1:8080` with two local chains and simulated traffic; see
[Run it locally](../README.md#run-it-locally). Every example below is written for that setup. The two demo chains have
the selectors `3379446385462418246` (`local-a`) and `3379446385462418247` (`local-b`). Some examples use `jq`.

## 2. Conventions

| Subject | Rule |
|---|---|
| Methods | `GET` and `HEAD` under `/api/v1`. Any other method on an operation is `405` with `Allow: GET, HEAD`. |
| Success | `Content-Type: application/json`; the event stream (`/api/v1/stream`) answers `text/event-stream`. |
| Errors | `Content-Type: application/problem+json`. |
| Headers | `Cache-Control: no-store` and `X-Request-Id: req-<hex>` on answers under `/api/v1`. Every answer of the listener, the probes and the dashboard's files included, carries `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Content-Security-Policy: frame-ancestors 'none'` and `Referrer-Policy: no-referrer`. |
| Chain selectors, amounts | Decimal strings. So are the ids of incidents, reorganisations and reconciliation runs. A selector parameter is between 1 and 18446744073709551615, an incident id between 1 and 9223372036854775807. |
| Hashes, addresses | Lowercase hex with `0x`. A parameter in mixed case is refused. A message id or a transaction hash is exactly 32 bytes, a sender exactly 20. |
| Times | RFC 3339 in UTC. A time parameter has the form `2026-12-11T10:00:00Z`, with up to nine decimal places on the seconds. |
| Parameters | An unknown parameter, an empty value, a repeated single-valued parameter or a malformed value is `400`. |
| Consistency | Each query runs in one read-only, repeatable-read transaction, limited to 5 seconds by default (`api.queryTimeout`). |
| Unknown path | Under `/api/v1`: `404` problem. Elsewhere under `/api/`: a plain-text `404`. |
| CORS | See below. |

See [28.1](spec/ARCHITECTURE.md#281-conventions).

### Errors

| Field | Content |
|---|---|
| `type` | `about:blank` |
| `title` | The HTTP status text. |
| `status` | The HTTP status code. |
| `detail` | What was wrong, for example `malformed limit` or `unknown query parameter: foo`. |
| `instance` | The request path. |
| `requestId` | The value of `X-Request-Id`. |

| Status | When |
|---|---|
| `200` | Success. |
| `400` | A parameter or cursor is not acceptable. |
| `404` | No such object, or no such operation. |
| `405` | A method other than `GET` or `HEAD`. |
| `500` | The query failed or ran out of time. The `detail` is a fixed text and carries no internal error. |
| `503` | No free event stream (with `Retry-After: 5`), or `/readyz` is not ready. |

### CORS

By default the API sends no CORS header. For an origin listed exactly in `http.corsOrigins`
([section 29](spec/ARCHITECTURE.md#29-the-configuration-file)) it answers with `Access-Control-Allow-Origin` and
`Vary: Origin`. It does not answer preflight requests: `OPTIONS` is `405`. CORS limits what a browser lets a web page
read; it does not restrict other clients.

### Pagination

Five lists are paged: messages, lanes, reorganisations, reconciliation runs and incidents. The others are returned
whole.

- `limit` is 1 to 200, default 50.
- A paged answer is `{"items": [...], "nextCursor": ...}`. To read the next page, repeat the request with the same
  filters and `cursor=<nextCursor>`. The list has ended when, and only when, `nextCursor` is `null`.
- The cursor is opaque. Using it with other filters is `400`. Changing `limit` between pages is allowed.
- With a filter on a computed flag, a page can be shorter than `limit`, or empty, and still have a `nextCursor`.
- A list is read live: there is no snapshot across pages. [28.1](spec/ARCHITECTURE.md#281-conventions) says what a
  client can miss or see twice while data changes.

To follow all pages:

```bash
cursor=
while :; do
  page=$(curl -s "http://127.0.0.1:8080/api/v1/messages?limit=200${cursor:+&cursor=$cursor}")
  printf '%s\n' "$page" | jq -r '.items[].messageId'
  cursor=$(printf '%s\n' "$page" | jq -r '.nextCursor // empty')
  [ -n "$cursor" ] || break
done
```

Filtering and sorting are per operation and are listed below. Only messages can be sorted by choice.

## 3. Operations

The groups are the tags of `api/openapi.yaml`. Field names below are those of its schemas; a field marked `?` may be
absent.

### Meta

#### `GET /api/v1/meta`

What is running. No parameters.

```bash
curl -s http://127.0.0.1:8080/api/v1/meta
```

| Field | Content |
|---|---|
| `name`, `version`, `commit`, `builtAt` | The binary. |
| `schemaVersion` | The database schema version the binary expects. |
| `startedAt` | When the process started. |
| `dataMode` | `live`, `simulated` or `mixed` ([section 31](spec/ARCHITECTURE.md#31-simulated-and-live-data)). |
| `notice` | That the project is independent and not affiliated with Chainlink Labs. |
| `apiVersion` | `v1`. |

### Chains

#### `GET /api/v1/chains` and `GET /api/v1/chains/{chainSelector}`

All chains, ordered by selector, as `{"items": [...]}`; or one chain. No query parameters. An unknown selector is `404`.

```bash
curl -s http://127.0.0.1:8080/api/v1/chains
curl -s http://127.0.0.1:8080/api/v1/chains/3379446385462418246
```

| Field | Content |
|---|---|
| `chainId`, `selector`, `name`, `displayName`, `family`, `networkType`, `dataSource`, `enabled` | Identity. |
| `finality` | `mode` (`tag` or `depth`), `depth?`, `tagOffset?`, `safeTag`, `source?` (`preset` or `configured`), `expectedFinalitySeconds?`. |
| `status`, `statusReason?` | `syncing`, `live`, `degraded`, `halted` or `unknown`. |
| `head?` | `number`, `hash`, `timestamp` (the chain's clock), `observedAt` (the service's clock). |
| `safe?`, `finalized?`, `verifiedThrough?` | The safe and finalized blocks, and the height that reconciliation has checked. |
| `ingest` | `nextBlock` and `lagBlocks` of the live stream, or `null` while there is none. |
| `providersHealthy`, `providersTotal` | Provider counts. |
| `lastReorgAt?`, `updatedAt` | |

### Providers

#### `GET /api/v1/providers`

The last written status of each RPC provider. Parameter: `chainSelector` (optional).

```bash
curl -s 'http://127.0.0.1:8080/api/v1/providers?chainSelector=3379446385462418246'
```

| Field | Content |
|---|---|
| `chainSelector`, `chainId`, `dataSource` | The chain. |
| `name`, `host` | The configured name, and scheme and host of the URL. With `hideHost` the name stands in for the host. |
| `state`, `circuit` | `healthy`, `degraded`, `rate_limited`, `circuit_open`, `unknown`; `closed`, `half_open`, `open`. |
| `latencyMs`, `successRate`, `requestsPerMinute`, `rateLimitedCount`, `consecutiveFailures` | Figures over `windowSeconds`, and counters. |
| `headNumber?`, `headLagBlocks?`, `supportsFinalizedTag`, `lastSuccessAt?` | |
| `lastError?` | `kind`, a fixed `message`, `at`. |
| `windowSeconds`, `updatedAt` | |

### Sync

#### `GET /api/v1/sync`

The read streams of each chain. Parameter: `chainSelector` (optional). Back-fill streams are described by the
specification; see the README status table for what runs today.

```bash
curl -s http://127.0.0.1:8080/api/v1/sync
```

| Field | Content |
|---|---|
| `chainSelector`, `chainId`, `dataSource`, `stream`, `kind` | `kind` is `live` or `backfill`. |
| `fromBlock`, `toBlock`, `nextBlock` | The range and the next block to read. |
| `status`, `haltKind`, `statusReason` | `active`, `complete` or `halted`; `range_failed`, `finality_violation` or `null`. |
| `percent`, `blocksPerSecond`, `etaSeconds` | `blocksPerSecond` and `etaSeconds` are `null` for a live stream. |
| `createdAt`, `updatedAt` | |

### Reorgs

Both lists are newest first. Parameters: `chainSelector`, `limit`, `cursor`.

#### `GET /api/v1/reorgs`

Reorganisations the service recorded.

```bash
curl -s 'http://127.0.0.1:8080/api/v1/reorgs?limit=20'
```

Fields: `id`, `chainSelector`, `chainId`, `dataSource`, `detectedAt`, `depth`, `ancestor?`, `oldTip`, `newHead`,
`blocksOrphaned`, `logsOrphaned`, `beyondFinality`.

#### `GET /api/v1/reconciliations`

Checks of final block ranges ([section 8](spec/ARCHITECTURE.md#8-finality-reconciliation)).

```bash
curl -s 'http://127.0.0.1:8080/api/v1/reconciliations?limit=20'
```

Fields: `id`, `chainSelector`, `chainId`, `dataSource`, `fromBlock`, `toBlock`, `checkedAt`, `logsStored`,
`logsRefetched`, `missing`, `extra`, `outcome` (`match`, `repaired`, `inconclusive`).

### Incidents

#### `GET /api/v1/incidents`

Newest `openedAt` first.

| Parameter | Values |
|---|---|
| `status` | `open`, `resolved` |
| `severity` | `info`, `warning`, `critical` |
| `chainSelector` | a selector |
| `kind` | one of `all_providers_down`, `chain_halted`, `reorg_beyond_finality`, `reconciliation_mismatch`, `unsupported_contract`, `decode_failures`, `messages_delayed`, `executions_failed`, `commit_unexecuted`, `finality_stalled`, `head_stalled`, `lane_cursed`, `lane_disabled` |
| `limit`, `cursor` | see Pagination |

```bash
curl -s 'http://127.0.0.1:8080/api/v1/incidents?status=open&severity=warning'
```

#### `GET /api/v1/incidents/{incidentId}`

One incident; `404` when there is none. The demo opens incidents after a few minutes.

```bash
ID=$(curl -s 'http://127.0.0.1:8080/api/v1/incidents?limit=1' | jq -r '.items[0].id')
curl -s "http://127.0.0.1:8080/api/v1/incidents/$ID"
```

| Field | Content |
|---|---|
| `id`, `kind`, `severity`, `status`, `resolution` | `resolution` is `cleared`, `expired` or `null`. |
| `title`, `summary`, `provenance`, `dataSource` | `provenance` is `observed` or `inferred`. |
| `chainSelector?`, `laneId?`, `messageId?` | What it is about. |
| `openedAt`, `updatedAt`, `resolvedAt?` | |
| `evidence` | A list of `label`, `value`, `href?`. |

### Messages

#### `GET /api/v1/messages`

Message summaries ([28.2](spec/ARCHITECTURE.md#282-messages-the-list)).

| Parameter | Meaning and limits |
|---|---|
| `sourceSelector`, `destSelector` | The lane, or one side of it. |
| `state` (repeat for more) | `sent`, `source_finalized`, `committed`, `failed`, `executed`, `orphaned`. Without it: all but `orphaned`. |
| `flag` (repeat for more) | `delayed`, `stalled`, `manual_execution_eligible`, `reorged`. A message must have all of those given. |
| `version` | `1.6` or `2.0` |
| `sender`, `receiver` | Exact bytes. A 20-byte `receiver` also matches the same address left-padded to 32 bytes. |
| `txHash` | Sent, committed or executed in this transaction. |
| `sentAfter`, `sentBefore` | Bounds on `orderingTime`; `sentAfter` must be before `sentBefore`. |
| `q` | 32 bytes: a message id or transaction hash. 20 bytes: a sender or receiver. |
| `sort` | `sentAt_desc` (default), `sentAt_asc`, or `updatedAt_desc`, which combines with `limit` and `cursor` only. |
| `limit`, `cursor` | see Pagination |

A filter on `delayed`, `stalled` or `manual_execution_eligible` examines at most `api.flagScanLimit` rows per request
(10,000 by default); continue with `nextCursor`.

```bash
curl -s 'http://127.0.0.1:8080/api/v1/messages?state=executed&version=2.0&limit=5'
```

#### `GET /api/v1/messages/{messageId}`

One message with its history. No query parameters. A malformed id is `400`, an unknown one `404`. Fields are in
section 4.

```bash
ID=$(curl -s 'http://127.0.0.1:8080/api/v1/messages?limit=1' | jq -r '.items[0].messageId')
curl -s "http://127.0.0.1:8080/api/v1/messages/$ID"
```

### Lanes

#### `GET /api/v1/lanes`

Lanes, sorted by source selector then destination selector
([28.4](spec/ARCHITECTURE.md#284-lanes-and-statistics)).

| Parameter | Meaning and limits |
|---|---|
| `windowSeconds` | Window of the counts: 1 to 2,592,000 (30 days), default 86,400. |
| `limit`, `cursor` | see Pagination |

There is no filter by chain.

```bash
curl -s 'http://127.0.0.1:8080/api/v1/lanes?windowSeconds=3600'
```

| Field | Content |
|---|---|
| `id` | `<source selector>-<destination selector>` |
| `source`, `dest` | `selector`, `indexed`, `chainId`, `name`, `displayName`, `dataSource`. |
| `dataSource`, `versions` | |
| `onRamps`, `offRamps` | `address`, `chainSelector`, `typeAndVersion`, `family`, `supported`, `unsupportedReason`, `active`, `confirmed`, `status`. |
| `status` of a ramp | `null`, or rule `lane-status/v1`: `gates`, `enabled`, `cursed`, `blockNumber`, `checkedAt`, `unknownReason`, `provenance`. |
| `counts` | `windowSeconds`, `messages`, `notExecuted`, `failed`, `delayed` (`count`, `lowerBound`), `endToEnd` (`p50`, `p95`, or `null`). |

The counts select by send time (`orderingTime`); the percentiles select by execution time.

### Stats

#### `GET /api/v1/stats/overview`

Totals over everything stored. No parameters.

```bash
curl -s http://127.0.0.1:8080/api/v1/stats/overview
```

| Field | Content |
|---|---|
| `dataMode` | |
| `messagesByState` | A count for each of the six states. |
| `notExecuted` | |
| `delayed`, `stalled` | `count` and `lowerBound`. `lowerBound` is true when the scan limit was reached or a lane could not be judged. |
| `openIncidents` | `info`, `warning`, `critical`. |
| `chains` | `syncing`, `live`, `degraded`, `halted`, `unknown`. |

#### `GET /api/v1/stats/latency`

The distribution of one latency.

| Parameter | Meaning and limits |
|---|---|
| `sourceSelector`, `destSelector` | Both or neither. Neither means all lanes. |
| `stage` | `end_to_end` (default), `source_finality`, `commit`, `execution_after_ready` |
| `windowSeconds` | 1 to 2,592,000, default 86,400. |

```bash
curl -s 'http://127.0.0.1:8080/api/v1/stats/latency?stage=end_to_end&windowSeconds=3600'
```

| Field | Content |
|---|---|
| `dataMode`, `stage`, `provenance`, `rule`, `windowSeconds`, `sourceSelector`, `destSelector` | What was measured. |
| `count`, `unwitnessedExcluded` | Samples used, and messages left out because their readiness time is only a bound. |
| `percentiles` | `p50`, `p90`, `p95`, `p99` in seconds, nearest rank; `null` without samples. |
| `histogram` | Cumulative counts `{leSeconds, count}` for 5, 10, 30, 60, 120, 300, 600, 900, 1,200, 1,800, 3,600, 7,200, 14,400, 43,200 and 86,400 seconds. |

### Alerts

#### `GET /api/v1/alerts/rules`

The alert rules with their thresholds, and the delivery channels. No parameters. A channel is shown by name, type and
filters; its URL and secret are not part of the answer.

```bash
curl -s http://127.0.0.1:8080/api/v1/alerts/rules
```

| Field | Content |
|---|---|
| `rules` | `kind`, `enabled`, `thresholds` (`name`, `seconds`, `laneId`, `chainSelector`). |
| `channels` | `name`, `type` (`log`, `webhook`), `minSeverity`, `kinds`, `dataSources`. |

The notifications that channels send are a separate document, `AlertNotification` in `api/openapi.yaml`
([section 26](spec/ARCHITECTURE.md#26-alert-delivery)).

### Stream

`GET /api/v1/stream` is described in section 5.

### Health

`GET /healthz`, `GET /readyz` and `GET /metrics` are described in section 7.

## 4. The message resource

See [28.3](spec/ARCHITECTURE.md#283-messages-one-message), and
[how the API reports a message](message-lifecycle.md#6-how-the-api-reports-this), which has an illustration.

### Identifiers

`messageId` is 32 bytes of hex. `laneId` is `<source selector>-<destination selector>`. `sequenceNumber` and `version`
(`1.6` or `2.0`) complete the identity. `source` and `dest` say whether that chain is indexed; a chain that is not has
no name or chain id here.

### Summary fields (list and detail)

| Field | Content |
|---|---|
| `state`, `stateProvenance` | [The states](message-lifecycle.md#3-the-states). |
| `flags`, `assessment` | [Lateness and flags](message-lifecycle.md#4-lateness-and-flags). `assessment` is `provenance`, `rule`, `reason`. |
| `sender`, `receiver`, `sentAt` | |
| `send`, `commit`, `execution` | Where the evidence is: `chainSelector`, `blockNumber`, `blockHash`, `logIndex`, `txHash`, `at`, `final`; `commit` adds `rootIndex`; `execution` adds `success` and `offRamp`. |
| `committedAt`, `executedAt` | `executedAt` is set for a successful execution only; `execution` is also set for a failed one. |
| `sourceReady` | Inferred by rule `source-ready/v1`, with its inputs, or `null`. |
| `attempts`, `failedAttempts`, `firstAttemptAt`, `lastAttemptAt` | |
| `orderingTime`, `updatedAt` | The sort keys. |
| `dataSource` | `live` or `simulated`; `simulated` if either side is. |

### Added by the detail

| Field | Content |
|---|---|
| `timeline` | Entries of `kind` `send`, `source_finality`, `commit`, `verification`, `execution`; `status` `done`, `pending`, `failed`, `not_observable`; `provenance`, `canonical`, `final`, `at`, `ref`, and what belongs to the kind. |
| `events` | Every event row, canonical or not: location, `contract`, `eventName`, `version`, `canonical`, `final`. |
| `expectations` | Rule `execution-delay/v1`: `reason`, `base`, `baseWitnessed`, `executionDue`, `stalledAt`, and `inputs` (the lane's thresholds and what is known of the destination chain). |
| `latency` | `endToEnd`, `commit`, `sourceFinality`, `executionAfterReady`: `seconds`, `provenance`, `rule`, `lowerBound`; or `null`. |
| `sendDetails` | `onRamp`, `bodyDecoded`, `feeToken`, `feeAmount`, `tokenTransfers`, `payloadLength`, `requestedFinality`; or `null`. |
| `anomalies` | `duplicate_send`, `selector_mismatch`, `version_mismatch`, `multiple_success`. |

An execution in the timeline can carry `details` about the transaction that executed it
([section 27](spec/ARCHITECTURE.md#27-execution-details)): `status` (`pending`, `done`, `unavailable`), `txFrom`,
`txTo`, `functionSelector`, `manual`, `verifiers`, `gasLimitOverride`. They are optional. `returnData` is served as
hex.

### Observed, inferred, simulated

**Observed** means read from a log or block, with its location. **Inferred** means derived by a named rule
(`source-ready/v1`, `execution-delay/v1`, `lane-status/v1`), with its inputs. `dataSource` and `dataMode` say whether
the data comes from a public network or a local or synthetic chain
([section 31](spec/ARCHITECTURE.md#31-simulated-and-live-data)).

## 5. The event stream

`GET /api/v1/stream` is a Server-Sent Events stream
([28.6](spec/ARCHITECTURE.md#286-the-event-stream), [ADR 0019](adr/0019-event-stream-hints-over-listen-notify.md)).

```bash
curl -N 'http://127.0.0.1:8080/api/v1/stream?topics=incident,messages'
```

`topics` is optional: a comma-separated list of `chain`, `provider`, `sync`, `reorg`, `incident`, `lane`, `messages`.
Without it the stream carries all of them. Each event is an `event:` line with a name and a `data:` line with JSON.

| Event | Topic | Data |
|---|---|---|
| `chain.updated` | `chain` | `chainSelector` |
| `provider.updated` | `provider` | `chainSelector` |
| `sync.updated` | `sync` | `chainSelector` |
| `reorg.detected` | `reorg` | `reorgId`, `chainSelector` |
| `incident.updated` | `incident` | `incidentId` |
| `lane.updated` | `lane` | `laneId` |
| `message.updated` | `messages` | `messageId`, `laneId` |
| `messages.changed` | `messages` | `laneId`, `count` |
| `resync` | always sent | `{}` |

An event is a **hint**: it names what changed and never carries the new value. Fetch the object with the operations
above. No event announces that a message became late, because lateness is computed when it is read; refresh on a timer
as well.

`resync` means that hints may have been lost: fetch again whatever you show. It is the first event of every stream and
is sent again when the server's database listener reconnects and when a slow client's buffer of 256 events overflows.

A line `: heartbeat` is sent every 15 seconds. The server sends no `id:` or `retry:` lines and ignores
`Last-Event-ID`, so there is no replay. When a client's write does not finish within the query timeout, or the service
stops, the connection ends; the client connects again and receives `resync`. A process holds at most
`api.streamMaxClients` streams (200 by default); the next request is `503` with a `Retry-After` header (5 seconds by
default).

## 6. Recipes

Set the lane once:

```bash
SRC=3379446385462418246
DST=3379446385462418247
```

**Which messages on a lane are late?** Repeat with `cursor` while `nextCursor` is not `null`. Use `flag=stalled` for
the second threshold. A message the service cannot judge has no flag, so an empty answer does not mean "on time"
([why](message-lifecycle.md#4-lateness-and-flags)).

```bash
curl -s "http://127.0.0.1:8080/api/v1/messages?sourceSelector=$SRC&destSelector=$DST&flag=delayed" \
  | jq '{nextCursor, late: [.items[] | {messageId, state, sentAt}]}'
```

**What happened to one message?**

```bash
ID=$(curl -s 'http://127.0.0.1:8080/api/v1/messages?limit=1' | jq -r '.items[0].messageId')
curl -s "http://127.0.0.1:8080/api/v1/messages/$ID" \
  | jq '{state, flags, assessment, timeline: [.timeline[] | {kind, status, provenance, at}]}'
```

**Is a chain halted or behind, and since when?** `lagBlocks` is the distance between the recorded head and the last
block read. When the providers stop answering, the recorded head stops too, so look at `head.observedAt` as well. The
chain resource has no "since" field; the incident's `openedAt` is that time (`chain_halted`, `reorg_beyond_finality`,
`all_providers_down`, `head_stalled`, `finality_stalled`).

```bash
curl -s http://127.0.0.1:8080/api/v1/chains \
  | jq '.items[] | {name, status, statusReason, lag: .ingest.lagBlocks, head: .head}'
curl -s "http://127.0.0.1:8080/api/v1/sync?chainSelector=$SRC"
curl -s "http://127.0.0.1:8080/api/v1/incidents?status=open&chainSelector=$SRC" \
  | jq '.items[] | {kind, openedAt, summary}'
```

**Which incidents are open?**

```bash
curl -s 'http://127.0.0.1:8080/api/v1/incidents?status=open' \
  | jq '.items[] | {id, kind, severity, openedAt, title}'
```

**How is the latency of a lane distributed over the last hour?**

```bash
curl -s "http://127.0.0.1:8080/api/v1/stats/latency?sourceSelector=$SRC&destSelector=$DST&windowSeconds=3600" \
  | jq '{count, percentiles, histogram}'
```

## 7. Probes and metrics

These are outside `/api/v1`. Every `sentinel run` process serves them, whatever its roles. They take no parameters.
They answer `GET` and `HEAD`; any other method gets `405` with `Allow: GET, HEAD`. Each answer carries an
`X-Request-Id`.

| Path | Answer |
|---|---|
| `/healthz` | `200` with `{"status":"ok"}` while the process serves. |
| `/readyz` | `200` with `status` `ready` when the database answers and has the expected schema version; otherwise `503` with `not_ready`. `checks` lists `database` and `schema`. |
| `/metrics` | Prometheus text format ([section 16](spec/ARCHITECTURE.md#16-metrics), [section 30](spec/ARCHITECTURE.md#30-protocol-metrics)). |

```bash
curl -s http://127.0.0.1:8080/readyz
curl -s http://127.0.0.1:8080/metrics | grep '^sentinel_http_'
```
