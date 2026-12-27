# CCIP Sentinel database

This document describes the PostgreSQL schema: what each table holds, what its keys and constraints prevent, which query
each index serves, and who writes and reads it. The schema itself is the contract:
[`db/migrations/`](../db/migrations/) (two files, `0001_foundation.sql` and `0002_protocol.sql`). Where this document
and a migration differ, the migration is right. Section numbers in link text refer to
[the specification](spec/ARCHITECTURE.md). The overall design is in [architecture.md](architecture.md).

The [README status section](../README.md#status) says what is implemented today. This document describes the schema as
it is and the design as the specification gives it.

The mapping from an index to a query comes from reading the SQL in the code, in the function named. Some of the
mappings are also asserted by the plan tests of `internal/api` and `internal/alert` (`explain_test.go`,
`plans_test.go`), which build large tables and are skipped unless `SENTINEL_TEST_PLANS=1`; where this document says
"asserted", a plan test names that index for that query. A table or index with no function named has no reader in the
code at this commit, and the text says so.

## Conventions

These are [13 Storage conventions](spec/ARCHITECTURE.md#13-storage-conventions) and the header comments of the
migrations.

| What | How it is stored |
|---|---|
| Hashes and addresses | `BYTEA`, never hex text, each with `CHECK (octet_length(...) = n)`: 32 for hashes and message ids, 20 for addresses, 4 for a function selector and for `finality_raw`. Three columns are not length-checked because they hold a chain's own encoding: `message_sends.receiver`, its copy `messages.receiver`, and `commit_roots.onramp` (32 bytes, left-padded, for an EVM source). The elements of the array `message_executions.verifiers` are not length-checked either. |
| Log topics and data | `topics BYTEA[]`, `data BYTEA`; `topic0` is also a column of its own. |
| EVM chain ids | `BIGINT`, `CHECK (chain_id > 0)` on `chains`. |
| CCIP chain selectors | `NUMERIC(20,0)` with `CHECK (x > 0 AND x < 18446744073709551616)`. An unsigned 64-bit value does not fit `BIGINT`, so a selector crosses the SQL boundary as decimal text with an explicit cast (`$1::numeric`, `selector::text`). |
| Block numbers, sequence numbers, log indexes | `BIGINT` (block and sequence numbers) and `INTEGER` (indexes), each `>= 0` in the tables that record events. The nullable copies of a position in `messages` (the block number and log index of the send, the commit and the execution) carry no such check. |
| Amounts | `NUMERIC(78,0)` for a fee or gas value, which can exceed 64 bits. |
| Times | `TIMESTAMPTZ`, always supplied by the application's `core.Clock`, never by `now()`, so that tests control time ([12 Time](spec/ARCHITECTURE.md#12-time)). The one exception is `schema_migrations.applied_at`, which the migration runner defaults to `CURRENT_TIMESTAMP`. |
| A row a reorganisation takes back | Marked, not deleted: `canonical = FALSE` and `orphaned_at` set, enforced by `CHECK (canonical = (orphaned_at IS NULL))` on every table that has the pair. Retention deletes such rows later. |
| Names | Tables are plural snake case. Block, log and sequence positions are `*_number`, `*_hash`, `log_index`. Times end in `_at`, except `block_time` and `*_time` columns that carry a chain's own clock. Indexes are named `<table>_<purpose>`. `id` columns are `GENERATED ALWAYS AS IDENTITY`. |
| Unknown | A nullable column means "not known", and the schema says so where it matters: for example `lane_contracts.enabled` NULL is never to be read as enabled. |

**Migrations.** Migrations are forward-only SQL files named `NNNN_name.sql`, embedded into the binary
([`db/embed.go`](../db/embed.go)) and applied by the runner in `internal/store/migrate`. `sentinel migrate up` takes a
PostgreSQL advisory lock, creates `schema_migrations` if it is missing, and applies each file that is not recorded in
its own transaction, recording `(version, name, checksum)` with it. Before it applies anything it checks the files
against the records: a recorded migration whose name or checksum changed, a recorded migration the binary does not have,
or a database that is ahead of the binary is an error. An applied file is therefore never edited. `sentinel migrate
status` lists each embedded migration as `applied` or `pending`.

**The schema check at start.** `sentinel run` does not apply migrations. It runs the same check as `migrate status` and
refuses to start if any embedded migration is pending or the database is ahead of the binary. `/readyz` makes a
narrower check: it answers 200 only while the database answers and the highest version in `schema_migrations` equals
the version the binary embeds; it does not look at names or checksums
([4 Process model](spec/ARCHITECTURE.md#4-process-model)).

## Who owns what

Each table has one owning package, which alone writes it ([3 Repository layout](spec/ARCHITECTURE.md#3-repository-layout)).
A package that needs to read another package's table keeps its own read-only SQL and tests it against the real schema
([ADR 0018](adr/0018-api-reads-tables-it-does-not-own.md)); `internal/api` reads, and writes nothing.

| Package | Tables |
|---|---|
| `internal/chain` | `chains`, `blocks`, `chain_state` |
| `internal/ingest` | `raw_logs`, `ingest_cursors`, `reorgs`, `reconciliation_runs` |
| `internal/rpc` | `provider_status` |
| `internal/registry` | `contracts`, `lane_contracts` |
| `internal/lifecycle` | `message_sends`, `message_executions`, `commit_roots`, `messages`, `lanes`, `decode_failures` |
| `internal/incident` | `incidents` |
| `internal/coord` | `leases`, `outbox` |
| `internal/store/migrate` | `schema_migrations` (created by the runner, not by a migration file) |

`internal/alert`, `internal/maintenance` and `internal/api` own no table. The code agrees with this table: a search of
the SQL outside test files and `internal/testkit` for `INSERT INTO`, `UPDATE` and `DELETE FROM` finds each table
written only by its owner.

## Entity-relationship diagrams

The diagrams show keys and the columns that relate tables, not every column. A solid line is a foreign key. A dashed line
is a relationship that the schema deliberately does not enforce with a key; the label says how the rows are matched.

### Chain following and ingestion

```mermaid
erDiagram
  chains {
    BIGINT chain_id PK
    NUMERIC selector UK
    TEXT name UK
    TEXT finality_mode
  }
  chain_state {
    BIGINT chain_id PK, FK
    TEXT status
    BIGINT head_number
    BIGINT finalized_number
    BIGINT verified_number
  }
  blocks {
    BIGINT chain_id PK, FK
    BYTEA hash PK
    BIGINT number
    BOOLEAN canonical
  }
  raw_logs {
    BIGINT chain_id PK, FK
    BYTEA block_hash PK
    INTEGER log_index PK
    BIGINT block_number
    BOOLEAN canonical
  }
  ingest_cursors {
    BIGINT chain_id PK, FK
    TEXT stream PK
    TEXT kind
    BIGINT next_block
    TEXT status
  }
  reorgs {
    BIGINT id PK
    BIGINT chain_id FK
    BIGINT depth
    BOOLEAN beyond_finality
  }
  reconciliation_runs {
    BIGINT id PK
    BIGINT chain_id FK
    TEXT outcome
  }
  provider_status {
    BIGINT chain_id PK, FK
    TEXT name PK
    TEXT state
  }
  chains ||--o| chain_state : "has"
  chains ||--o{ blocks : "window"
  chains ||--o{ raw_logs : "logs"
  chains ||--o{ ingest_cursors : "streams"
  chains ||--o{ reorgs : "detected"
  chains ||--o{ reconciliation_runs : "checked"
  chains ||--o{ provider_status : "providers"
```

### Contracts and lanes

```mermaid
erDiagram
  chains {
    BIGINT chain_id PK
    NUMERIC selector UK
  }
  contracts {
    BIGINT chain_id PK, FK
    BYTEA address PK
    TEXT role
    TEXT family
    BOOLEAN supported
  }
  lane_contracts {
    BIGINT chain_id PK, FK
    TEXT role PK
    NUMERIC remote_selector PK
    BYTEA address PK, FK
    BOOLEAN active
    BOOLEAN confirmed
  }
  lanes {
    NUMERIC source_selector PK
    NUMERIC dest_selector PK
  }
  chains ||--o{ contracts : "has"
  contracts ||--o{ lane_contracts : "serves"
  chains }o..o{ lanes : "selectors, no key"
```

### Messages

```mermaid
erDiagram
  chains {
    BIGINT chain_id PK
  }
  raw_logs {
    BIGINT chain_id PK
    BYTEA block_hash PK
    INTEGER log_index PK
  }
  decode_failures {
    BIGINT chain_id PK, FK
    BYTEA block_hash PK, FK
    INTEGER log_index PK, FK
    TEXT reason
  }
  message_sends {
    BIGINT chain_id PK, FK
    BYTEA block_hash PK
    INTEGER log_index PK
    BYTEA message_id
    BOOLEAN final
    BOOLEAN ready
  }
  message_executions {
    BIGINT chain_id PK, FK
    BYTEA block_hash PK
    INTEGER log_index PK
    BYTEA message_id
    BOOLEAN success
  }
  commit_roots {
    BIGINT chain_id PK, FK
    BYTEA block_hash PK
    INTEGER log_index PK
    INTEGER root_index PK
    BIGINT min_seq_nr
    BIGINT max_seq_nr
  }
  messages {
    BYTEA message_id PK
    TEXT state
    BIGINT send_chain_id FK
    BIGINT commit_chain_id FK
    BIGINT exec_chain_id FK
    TIMESTAMPTZ ordering_time
  }
  lanes {
    NUMERIC source_selector PK
    NUMERIC dest_selector PK
  }
  raw_logs ||--o| decode_failures : "quarantines"
  chains ||--o{ message_sends : "source chain"
  chains ||--o{ message_executions : "destination chain"
  chains ||--o{ commit_roots : "destination chain"
  chains ||--o{ messages : "send, commit, execution"
  raw_logs ||..o| message_sends : "same log identity, no key"
  raw_logs ||..o| message_executions : "same log identity, no key"
  raw_logs ||..o{ commit_roots : "same log identity, no key"
  message_sends }o..o| messages : "message_id, no key"
  message_executions }o..o| messages : "message_id, no key"
  commit_roots }o..o{ messages : "sequence range, no key"
  lanes }o..o{ messages : "source and dest selector, no key"
```

### Alerts, incidents and coordination

```mermaid
erDiagram
  chains {
    BIGINT chain_id PK
  }
  incidents {
    BIGINT id PK
    TEXT kind
    TEXT dedup_key
    TEXT status
    BIGINT chain_id FK
  }
  outbox {
    BIGINT id PK
    TEXT topic
    TEXT dedup_key
    TIMESTAMPTZ delivered_at
  }
  leases {
    TEXT name PK
    TEXT holder
    BIGINT fencing_token
    TIMESTAMPTZ expires_at
  }
  chains |o--o{ incidents : "concerns"
  incidents ||..o{ outbox : "payload names the incident id"
```

`leases` has no relationship to another table: its `name` (`ingest/<chain id>`, `alerts/evaluator`,
`maintenance/retention`) is a convention, not a key.

## The tables

Each subsection says what one row means, then the key and constraints, the foreign keys, the indexes, who writes and
reads it, and how rows leave. "Hint" means a trigger that sends a `pg_notify` on the channel `sentinel_events` when a row
changes, which the event stream turns into a hint for connected clients
([28.6](spec/ARCHITECTURE.md#286-the-event-stream)). The triggers are defined at the end of `0002_protocol.sql`.

### Owned by `internal/chain`

#### `chains`

One row per chain the service knows, indexed or kept disabled. The configuration is the source of truth: the rows are
written from it at start-up ([29](spec/ARCHITECTURE.md#29-the-configuration-file)).

- **Key and uniqueness.** Primary key `chain_id`. `selector` and `name` are each `UNIQUE`, so two chains cannot claim
  one CCIP selector or one configured name.
- **Checks that encode an invariant.** `family = 'evm'`; `network_type` in (`mainnet`, `testnet`, `local`); `data_source`
  in (`live`, `simulated`), the label the API puts on every chain-derived fact. The finality policy carries only the
  parameter of its mode: `(finality_mode = 'depth') = (finality_depth > 0)`, and `finality_tag_offset` is zero unless the
  mode is `tag` ([6.1](spec/ARCHITECTURE.md#61-finality-policy)).
- **Foreign keys.** None. Almost every other table references it.
- **Indexes.** The two unique constraints. Lookups by selector (`c.selector = $1::numeric`) are in the API's chain,
  incident and message queries and in the alert rules.
- **Written by** `chain.SyncConfiguredChains` (insert and update; a chain removed from the configuration is set
  `enabled = FALSE`). **Read by** most packages that query the database: `chain`, `ingest`, `registry`, `lifecycle`,
  `alert`, `api` and `coord`.
- **Leaves.** Never deleted.

#### `chain_state`

One row per chain: where the chain is and how far the indexer has come. It holds the last recorded head, safe and
finalized blocks, the chain's status, and `verified_number`, the highest block that was read again after it became final
and found to match ([8](spec/ARCHITECTURE.md#8-finality-reconciliation)).

- **Key.** Primary key `chain_id`, which is also a foreign key to `chains`.
- **Checks.** A block number and its hash are both set or both null, for each of head, safe and finalized. `status` in
  (`syncing`, `live`, `degraded`, `halted`, `unknown`).
- **Indexes.** The primary key serves every read (`chain.Store.Position`, the chain metrics collector, the API's
  chain queries, the alert rules for stalled heads).
- **Written by** `chain.Store`: `SetPosition`, `SetStatus`, `SetVerified`, `Rewind`, called inside the ingestion engine's
  transactions and by the registry for the `unknown` status. **Hint** `chain` when the status, a block or the verified
  height changes.
- **Leaves.** Never deleted.

#### `blocks`

The sparse block window: the canonical blocks above the finalized block that the indexer read logs from, and the anchor
block of each range read. It exists to detect reorganisations ([6.2](spec/ARCHITECTURE.md#62-the-block-window),
[ADR 0003](adr/0003-sparse-block-window-anchored-reads.md)). A block hash commits to all its ancestors, so confirming
that the newest stored block is still canonical confirms the stored ones below it.

- **Key.** Primary key `(chain_id, hash)`: a hash identifies a block on every fork, so a replaced block and its
  replacement are two rows.
- **Unique index.** `blocks_canonical_height` on `(chain_id, number) WHERE canonical`: at most one canonical block per
  height. The database enforces the invariant the reorganisation logic relies on.
- **Checks.** `canonical = (orphaned_at IS NULL)`; hash and parent hash are 32 bytes.
- **Foreign keys.** `chain_id` to `chains`.
- **Indexes.** `blocks_canonical_height` serves `chain.Store.Tip` and `Descending` (the newest canonical block, and
  canonical blocks below a height). `blocks_height` on `(chain_id, number)` is shaped for `Store.Prune`, which deletes
  `number <= finalized` whether the block is canonical or not.
- **Written by** `chain.Store.Append` (inside the ingestion transaction), `Orphan` (rollback), `Prune`. **Read by**
  `chain.View` through `core.BlockWindow`.
- **Leaves.** `Prune` deletes the rows at or below the finalized height each time the finalized block advances
  ([7.3](spec/ARCHITECTURE.md#73-the-write-transaction) step 7).

### Owned by `internal/ingest`

#### `raw_logs`

Every log the indexer matched, on every fork it saw, exactly as the chain emitted it.

- **Key.** Primary key `(chain_id, block_hash, log_index)`: a log's identity is its block's hash and its index in the
  block. Because the block hash is part of the key, the same position on two forks is two rows, and the same log read
  twice is one. The insert is `ON CONFLICT (chain_id, block_hash, log_index) DO UPDATE ... WHERE NOT raw_logs.canonical`
  (`Engine.insertRawLogsFrom`): a log already stored and canonical is left alone, and one whose block was orphaned and is
  canonical again is restored. A replayed log therefore cannot produce a second row
  ([ADR 0002](adr/0002-raw-log-identity-and-marking.md), [7.3](spec/ARCHITECTURE.md#73-the-write-transaction)). A
  reconciliation repair may also replace the content of a stored row (`replaceContent`), and records `source =
  'reconcile'`.
- **Checks.** `canonical = (orphaned_at IS NULL)`; `source` in (`live`, `backfill`, `reconcile`); lengths of hash (32),
  address (20) and `topic0` (32).
- **Foreign keys.** `chain_id` to `chains`. Event rows and `decode_failures` refer to a raw log by the same identity;
  only `decode_failures` has a key to it.
- **Indexes.**
  - `raw_logs_canonical_position` on `(chain_id, block_number, log_index) WHERE canonical`: the rollback statement
    `UPDATE raw_logs ... WHERE chain_id = $1 AND canonical AND block_number > $2` (`Engine.orphanRawLogs`).
  - `raw_logs_canonical_event` on `(chain_id, address, topic0, block_number) WHERE canonical`: the reconciler's read of
    the stored logs that match a filter in a block range (`Engine.readCanonicalLogs`).
  - `raw_logs_tx` on `(chain_id, tx_hash)`: no reader in the code at this commit.
  - `raw_logs_orphaned_age` on `(orphaned_at, chain_id, block_number, log_index, block_hash) WHERE NOT canonical`: the
    retention delete, which takes non-canonical rows oldest first (`ingest.PruneOrphanedLogs`).
- **Written by** `ingest.Engine` (insert, mark non-canonical on rollback and repair). **Read by** the reconciler and by
  `lifecycle` when it retries a quarantined log (`selectRetryLogs`).
- **Leaves.** Non-canonical rows are deleted `OrphanedLogRetention` after they were orphaned
  ([9.4](spec/ARCHITECTURE.md#94-retention)). Canonical rows are kept.

#### `ingest_cursors`

Ingestion progress. Each chain has one `live` stream that follows the head, and any number of bounded `backfill` streams
that cover history for a filter that was added later. `next_block` is the first block not yet ingested, and it moves in
the same transaction that stores the logs of the blocks before it ([7.1](spec/ARCHITECTURE.md#71-streams-and-cursors)).
The live stream is named `live`. A back-fill stream is named `backfill/<origin>/<first>-<last>/<filter fingerprint>`.
The origin is `backlog` (the live stream started, or came back, more than one segment behind the finalized block),
`filter` (the log filter gained addresses) or `history` (a range asked for through the engine). Workers read the
streams of a chain newest first, and a stream is `complete` once its `next_block` has passed its `to_block`.

- **Key.** Primary key `(chain_id, stream)`. Creating a stream under a name that exists sets it back: `INSERT ... ON
  CONFLICT (chain_id, stream) DO UPDATE` makes it `active` again at the first block of its range, so a range that a
  split or a filter change names is read, whatever was read under that name before. Reading it again changes nothing
  that is stored.
- **Unique index.** `ingest_cursors_one_live` on `(chain_id) WHERE kind = 'live'`: a chain cannot have two live streams.
  It also serves the lookups of the live cursor (`kind = 'live'`, for example in the alert rules).
- **Checks.** `next_block >= from_block`; `to_block IS NULL OR to_block >= from_block`; `next_block <= to_block + 1`;
  `(kind = 'live') = (to_block IS NULL)` (a live stream has no end, a back-fill stream has one); a live stream always has
  `from_block_time`; `(status = 'halted') = (halt_kind IS NOT NULL)`, so a stream is halted for a recorded reason, and
  `halt_kind` is `range_failed` or `finality_violation`, which decides whether it resumes by itself
  ([7.7](spec/ARCHITECTURE.md#77-status-halting-and-resuming)).
- **Foreign keys.** `chain_id` to `chains`.
- **Written by** `ingest.Engine`: create, advance `next_block`, halt, change the filter. **Read by** the engine (the
  live cursor is locked `FOR UPDATE` at the start of each write transaction), the API (sync streams) and the alert rules.
  **Hint** `sync` when `next_block`, `status` or `filter_hash` changes.
- **Leaves.** No retention job deletes cursors.

#### `reorgs`

One row per reorganisation the engine detected, including one beyond finality. The block window is sparse, so the true
fork point lies between the surviving ancestor and the first replaced block: `depth` is an upper bound on the number of
replaced blocks.

- **Key.** `id`, generated.
- **Checks.** `depth > 0`; `ancestor_number` and `ancestor_hash` are both set or both null; `beyond_finality OR
  ancestor_number IS NOT NULL`, so the ancestor is missing only when a final block itself was replaced.
- **Foreign keys.** `chain_id` to `chains`.
- **Indexes.** `reorgs_chain_time` on `(chain_id, detected_at DESC, id DESC)`: the latest reorganisation of a chain and
  the per-chain list (`api` chain queries, `listReorgs`). `reorgs_time` on `(detected_at DESC, id DESC)`: the list
  across chains (`listReorgs`).
- **Written by** `Engine.insertReorg`, in the rollback transaction ([7.4](spec/ARCHITECTURE.md#74-rollback)) and in the
  transaction that halts a chain on a finality violation. **Read by** the API and by the alert rules, which use it to
  void the record of a chain's OffRamp list
  ([21.1](spec/ARCHITECTURE.md#211-discovery)). **Hint** `reorg` on insert.
- **Leaves.** Kept: reorganisations are the record of what went wrong.

#### `reconciliation_runs`

The result of reading a final block range again and comparing it with what is stored
([8](spec/ARCHITECTURE.md#8-finality-reconciliation)).

- **Key.** `id`, generated.
- **Checks.** `outcome` in (`match`, `repaired`, `inconclusive`); `to_block >= from_block`; `outcome <> 'match' OR
  (missing = 0 AND extra = 0)`, so a run cannot be recorded as a match while it found a difference.
- **Foreign keys.** `chain_id` to `chains`.
- **Indexes.** `reconciliation_runs_chain_time` on `(chain_id, checked_at DESC, id DESC)`: the API's list of runs of a
  chain (`listReconciliations`). `reconciliation_runs_match_age` on `(checked_at, id) WHERE outcome = 'match'`: the
  retention delete (`ingest.PruneReconciliationRuns`).
- **Written by** `Engine.insertReconciliationRun`. **Read by** the API.
- **Leaves.** `match` rows are deleted `ReconcileRunRetention` after `checked_at`. Runs that repaired something or
  were inconclusive are kept.

### Owned by `internal/rpc`

#### `provider_status`

The latest health snapshot of each RPC provider of each chain, written by the process that uses the provider so that any
API replica can serve it.

- **Key.** Primary key `(chain_id, name)`.
- **Checks.** `state` in (`healthy`, `degraded`, `rate_limited`, `circuit_open`, `unknown`); `circuit` in (`closed`,
  `half_open`, `open`); counts and latencies are non-negative; `success_rate` between 0 and 1. `host` holds scheme and
  host only: paths, queries and credentials never reach the database (a provider URL is a secret).
- **Foreign keys.** `chain_id` to `chains`.
- **Indexes.** The primary key. The API reads providers by chain.
- **Written by** `rpc.StatusWriter`: an upsert per provider on each probe interval, and a delete of names no longer
  configured for the chain. **Read by** the API. **Hint** `provider` on any change.
- **Leaves.** Rows for providers that are no longer configured are deleted by the writer.

### Owned by `internal/registry`

#### `contracts`

Every CCIP contract found for a chain: its Router, and the OnRamps and OffRamps the Router names or the operator
configured. An unsupported contract is recorded, with the reason, so that it can be reported, and is not indexed
([21.1](spec/ARCHITECTURE.md#211-discovery), [ADR 0015](adr/0015-contract-discovery-from-the-router.md)).

- **Key.** Primary key `(chain_id, address)`.
- **Checks that encode an invariant.**
  - `supported = (unsupported_reason IS NULL)`: an unsupported contract always says why (`older_version`,
    `unknown_version`, `unreadable`, `selector_mismatch`).
  - `NOT supported OR role = 'router' OR family IS NOT NULL`: a supported ramp has a family (`1.6` or `2.0`).
  - Columns that belong to one role are null for the others: `fee_quoter` only on an OnRamp, `arm_proxy` and the three
    `ramps_read_*` columns only on a Router.
  - The pairs `manual_execution_threshold_seconds` and `_block`, and `ramps_read_block_number`, `_block_time` and
    `ramps_read_at`, are each all set or all null.
- **Foreign keys.** `chain_id` to `chains`. `lane_contracts` refers to this table.
- **Indexes.** The primary key. The queries that read it join on `(chain_id, address)` (the alert rules'
  completeness queries, `loadLaneVersions`; the plan test for lane versions names `contracts_pkey`).
- **Written by** `registry`: discovery, confirmation and status checks. **Read by** the registry, the API and the alert
  rules.
- **Leaves.** Not deleted. Discovery never removes an address from the filter.

#### `lane_contracts`

Which ramp serves which remote chain, and what the ramp last said about that lane. One row per chain, role, remote chain
and ramp, because several OffRamps can serve one source chain.

- **Key.** Primary key `(chain_id, role, remote_selector, address)`.
- **Foreign key.** `(chain_id, address)` to `contracts`.
- **Checks that encode an invariant.**
  - `confirmed = (named_block_number IS NULL)`: a pair is unconfirmed exactly while it records the block of the read
    that found it, and `(named_block_number IS NULL) = (named_block_hash IS NULL)`. The ramp of an unconfirmed pair is
    not followed ([21.1](spec/ARCHITECTURE.md#211-discovery), "Confirmation").
  - `fee_quoter_enabled IS NULL OR role = 'onramp'`.
  - `status_block_number IS NULL OR status_checked_at IS NOT NULL`.
  - The five status columns (`enabled`, `fee_quoter_enabled`, `cursed`, `globally_cursed`, `router_cursed`) are
    nullable: NULL is "not known", with the reason in `status_error`, and is never to be read as enabled or not cursed
    ([21.3](spec/ARCHITECTURE.md#213-lane-status)).
- **Indexes.** `lane_contracts_remote` on `(remote_selector)`: lookups that start from a lane's selectors and not from a
  chain id, such as `laneVersionsQuery` in `internal/api` (asserted).
- **Written by** `registry`: `Discover`, `Confirm`, `CheckStatus`. **Read by** the registry, the API and the lane status rules of `internal/alert`. **Hint** `lane` on insert, delete, and a change of `active`, `confirmed` or a status column.
- **Leaves.** A pair the Router no longer names is kept, marked inactive. A pair that was named only on a block that was
  replaced is deleted (`registry` confirmation).

### Owned by `internal/lifecycle`

The event rows record what was seen on a chain. They carry no foreign key to `raw_logs`: each kind of row is retained by
its own `orphaned_at`, and a summary has to be recomputed when its event rows go, which a cascade would not do
([22.1](spec/ARCHITECTURE.md#221-event-rows)). Their columns `canonical`, `orphaned_at`, `final`, `observed_at` and
`observed_source` have the same meaning on all three:

- `final`: the block is at or below the chain's recorded finalized block.
- `observed_at` and `observed_source` (`live`, `backfill`, `reconcile`): the time of the transaction that first stored the
  row, and where it came from.
- A fact (`final`, `ready`) is the record of an observation and stands while the row is canonical. A row that stops being
  canonical loses its facts, which `CHECK (canonical OR NOT final)` enforces on all three tables, and `CHECK (canonical
  OR NOT (final OR ready))` on sends.

#### `message_sends`

One row per `CCIPMessageSent` log, on the source chain, once per fork on which the log was seen.

- **Key.** Primary key `(chain_id, block_hash, log_index)`, the identity of the raw log it was decoded from. Storing a
  log twice changes nothing: an existing canonical row is left exactly as it is, and an orphaned one is restored and
  starts without its facts ([22.4](spec/ARCHITECTURE.md#224-project) step 2).
- **Foreign keys.** `chain_id` to `chains`.
- **Checks that encode an invariant.**
  - Readiness is all or nothing: `ready = (ready_by IS NOT NULL)`, and likewise for `ready_block_number`,
    `ready_head_time` and `ready_observed_at`; `ready OR NOT ready_witnessed`.
  - `ready OR NOT final`: a send that is final is ready, so a statement that makes a send final makes it ready too
    ([22.3](spec/ARCHITECTURE.md#223-facts-that-depend-on-how-far-a-chain-has-come)).
  - `(finality_mode = 'depth') = (finality_depth > 0)`.
  - `body_decoded` ties the body fields together: when a 2.0 message's packed body has an unknown version, the sequence
    number, receiver and payload length are all NULL; otherwise they are all set.
- **Indexes.**
  - `message_sends_message` on `(message_id)`: the send history of one message (`loadSendRows` in the projector, and the
    API's `sendEventsQuery`, asserted).
  - `message_sends_tx` on `(tx_hash)`: the message list's filter by transaction hash (`messageHashLookupCTE`, asserted).
  - `message_sends_not_final` and `message_sends_not_ready`, both on `(chain_id, block_number)` for canonical rows that
    are not yet final, or not yet ready: what the next position of the chain can change (`Projector.advanceSends`).
  - `message_sends_orphaned` on `(orphaned_at) WHERE NOT canonical`: the retention delete (`PruneOrphaned`).
  - `message_sends_orphaned_sequence` on `(chain_id, dest_selector, sequence_number) WHERE NOT canonical`: whether a
    sequence number was taken from a send by a reorganisation, which makes a later send with it ready only when final
    (`advanceSends`, `sequence_reorged`).
- **Written by** `lifecycle.Projector` (insert, restore, revert, facts, retention). **Read by** the projector, and by the
  API for one message's history.
- **Leaves.** Non-canonical rows are deleted `OrphanedLogRetention` after `orphaned_at`
  ([22.6](spec/ARCHITECTURE.md#226-retention)); the summary is folded again in the same call.

#### `message_executions`

One row per `ExecutionStateChanged` log on the destination chain, that is, one per attempt that left a log.

- **Key.** Primary key `(chain_id, block_hash, log_index)`; the same replay property as `message_sends`.
- **Foreign keys.** `chain_id` to `chains`.
- **Checks.** `canonical OR NOT final`; `(enrichment = 'done') = (enriched_at IS NOT NULL)`; `enrichment` in (`pending`,
  `done`, `unavailable`). `success` is a boolean because the contracts emit only the states success (2) and failure (3).
- **Enrichment columns.** `tx_from`, `tx_to`, `tx_selector`, `manual`, `verifiers`, `gas_limit_override` come from the
  transaction that carried the event. They are fetched after ingestion by a worker under the chain's lease
  ([27](spec/ARCHITECTURE.md#27-execution-details)), are optional everywhere and never enter a summary.
- **Indexes.**
  - `message_executions_message` on `(message_id)`: the attempts of one message (`loadExecutionRows`; the API's
    `executionEventsQuery`, asserted).
  - `message_executions_tx` on `(tx_hash)`: the filter by transaction hash (`messageHashLookupCTE`, asserted).
  - `message_executions_not_final` on `(chain_id, block_number) WHERE canonical AND NOT final`
    (`Projector.advanceExecutions`).
  - `message_executions_sequence` on `(chain_id, offramp, source_selector, sequence_number) WHERE canonical`: which
    sequence numbers of a source an OffRamp has attempted, for the rule that looks for committed messages nobody
    executed (`missingSequencesQuery` in `internal/alert`, asserted).
  - `message_executions_enrich` on `(chain_id, block_number, log_index) WHERE canonical AND enrichment = 'pending'`: the
    enrichment queue (`Projector.pendingEnrichments`).
  - `message_executions_orphaned` on `(orphaned_at) WHERE NOT canonical`: retention.
- **Written by** `lifecycle.Projector`, and by the enrichment worker for the enrichment columns. **Read by** the
  projector, the API and the alert rules.
- **Leaves.** As `message_sends`.

#### `commit_roots`

One row per Merkle root of a `CommitReportAccepted` log (CCIP 1.6), on the destination chain. One log carries several
roots, so the key has a fourth column. A root covers a range of sequence numbers of one source chain and names no
message.

- **Key.** Primary key `(chain_id, block_hash, log_index, root_index)`; `root_index` counts the blessed roots first, then
  the unblessed.
- **Foreign keys.** `chain_id` to `chains`.
- **Checks.** `max_seq_nr >= min_seq_nr`; `canonical OR NOT final`; the usual canonical pair.
- **Indexes.**
  - `commit_roots_cover` on `(dest_selector, source_selector, max_seq_nr) WHERE canonical`, and
    `commit_roots_orphaned_cover`, the same for `NOT canonical`: the roots that cover a sequence number, for the
    message's history (`buildCommitEventsQuery`, asserted) and the projector's match of roots to messages
    (`loadRootRows`).
  - `commit_roots_tx` on `(tx_hash)`: the filter by transaction hash (`messageHashLookupCTE`, asserted).
  - `commit_roots_not_final` on `(chain_id, block_number) WHERE canonical AND NOT final` (`Projector.advanceRoots`).
  - `commit_roots_lane_time` on `(chain_id, source_selector, block_time, block_hash, log_index, root_index) WHERE
    canonical`: the canonical roots of one lane, oldest first, which are the candidates of the rule for committed
    messages nobody executed (`commitCandidatesQuery`, asserted). The source selector is in the key so that a
    destination with many sources does not read every source's roots to find one's.
  - `commit_roots_time` on `(chain_id, block_time) WHERE canonical`: no reader in the code at this commit.
  - `commit_roots_orphaned` on `(orphaned_at) WHERE NOT canonical`: retention.
- **Written by** `lifecycle.Projector`. **Read by** the projector, the API and the alert rules.
- **Leaves.** Non-canonical rows are deleted `OrphanedLogRetention` after `orphaned_at`, as for `message_sends`.
  Unlike there, deleting a root alone does not fold any summary again (`internal/lifecycle/prune.go`).

#### `messages`

One row per message id: the summary that the API lists, filters and sorts. It is computed from the message's event rows
by one pure function (`lifecycle.Fold`) and rewritten under a row lock whenever one of them changes, in the transaction
that changes it ([22.2](spec/ARCHITECTURE.md#222-the-summary-row),
[22.5](spec/ARCHITECTURE.md#225-why-the-summary-does-not-depend-on-the-order-of-arrival),
[ADR 0014](adr/0014-event-rows-and-folded-summary.md)). Apart from `created_at` and `updated_at`, every column is a
function of the event rows and of nothing else; anything that depends on configuration or on the time of day (lateness,
latencies) is computed when it is read. For each of the send, the first covering commit root and the deciding execution
(the first success, or else the last failure) it holds the chain, block, log index, transaction hash and time.

- **Key.** Primary key `message_id`, 32 bytes. There is exactly one summary per message however many forks it was seen on.
- **Foreign keys.** `send_chain_id`, `commit_chain_id`, `exec_chain_id` to `chains`. No key to the event rows (see above).
- **Checks that encode an invariant.**
  - The state has the evidence it names: `executed` needs `exec_success IS TRUE`; `failed` needs `exec_success IS FALSE`;
    `committed` needs a commit; `sent`, `source_finalized` and `committed` need an observed send; `source_finalized`
    needs `source_ready`; `sent` needs `NOT source_ready`.
  - Each group of columns is all set or all null: `(send_chain_id IS NULL) = (send_block_hash IS NULL)` and
    `= (sent_at IS NULL)`, and likewise for the commit and the execution.
  - `failed_attempts <= attempts`; `source_ready OR NOT source_final`; `source_ready OR NOT source_ready_witnessed`.
  - A row with a state has a version, both selectors and an `ordering_time`.
  - `state` and the columns that depend on it may be NULL only in a **placeholder**, a row inserted so that it can be
    locked. See the trigger below.
- **Trigger.** `messages_state_at_commit` is a deferred constraint trigger, queued only for rows written without a state,
  that calls `messages_require_state()` at commit. If a row still has no state, the transaction fails with
  `integrity_constraint_violation`. A placeholder therefore cannot outlive its transaction: it is folded (given a
  state), deleted, or the transaction does not commit.
- **Indexes.** All lists are ordered by `(ordering_time, message_id)`. The list's cursor, the sort and the filters are
  built in `buildMessagePageQuery` and `listMessages` in `internal/api`.
  - `messages_order` `(ordering_time, message_id)`: the unfiltered list, newest or oldest first (asserted).
  - `messages_lane_order` `(source_selector, dest_selector, ordering_time, message_id)`: a lane's list, and by its leading
    column a source chain's; also the stored counts of a lane (`buildLaneStoredCountsQuery`, asserted).
  - `messages_dest_order` `(dest_selector, ordering_time, message_id)`: the list of a destination chain.
  - `messages_sender_order`, `messages_receiver_order`, `messages_state_order`, `messages_version_order`: the filters on
    `sender`, `receiver`, `state` and `version`. The state index also serves the overview's count by state
    (`overviewStateCountsQuery`, asserted).
  - `messages_updated` `(updated_at, message_id)`: the sort `updatedAt_desc`, which is how a client follows changes
    (asserted).
  - `messages_reorged` `(ordering_time, message_id) WHERE reorged`: the filter on the `reorged` flag.
  - `messages_pending` `(dest_selector, source_selector, ordering_time, message_id) WHERE state IN ('sent',
    'source_finalized', 'committed', 'failed')`: the messages not yet executed, oldest first per lane, which the
    lateness filters read ([28.2](spec/ARCHITECTURE.md#282-messages-the-list) says the flag filters use the index the
    page would use without the flag).
  - `messages_ready_pending` `(source_selector, dest_selector, source_ready_head_time, message_id) WHERE source_ready AND
    state IN ('source_finalized', 'committed', 'failed')`: the candidates of the delayed rule (`delayedCandidatesQuery`
    in `internal/alert`) and of the flag filters (`buildLaneFlagCandidateQuery`), both asserted.
  - `messages_failed` `(source_selector, dest_selector, exec_time, message_id) WHERE state = 'failed'`: the failed
    executions rule (`failedCandidatesQuery`, asserted).
  - `messages_sequence` `(dest_selector, source_selector, sequence_number) WHERE version = '1.6'`: the 1.6 messages a
    commit root covers (`collectRootMessages` in the projector, and the join in `messageHashLookupCTE`).
  - `messages_commit_tx` `(commit_tx_hash) WHERE commit_tx_hash IS NOT NULL`: no reader in the code at this commit.
  - `messages_executed`, `messages_ready_seen`, `messages_committed`: latency statistics over a window
    (`buildLaneLatencyQuery`, `buildLatencyQueries`, asserted). A message counts in the window in which the later end of
    the measured interval falls. `messages_ready_seen` puts `source_ready_witnessed` before the time, so that witnessed
    and unwitnessed readiness are each one range of a lane.
- **Written by** `lifecycle.Projector` only (`finish`). **Read by** the API and the alert rules. Hints for summaries are
  sent by the projector itself, one per lane and transaction.
- **Leaves.** A summary whose last event row disappears is deleted with it (a message with no send and no execution has no
  summary). Otherwise kept.

#### `lanes`

One row per pair of source and destination selector for which an event was stored. Its purpose is a lock: the projector
locks a lane's row, in `(source, destination)` order, before it matches commit roots with messages. Under `READ
COMMITTED`, a transaction that stores a root and one that creates a covered message cannot see each other's rows and
share no other row to wait on; the lane row is the row they share
([22.5](spec/ARCHITECTURE.md#225-why-the-summary-does-not-depend-on-the-order-of-arrival)).

- **Key.** Primary key `(source_selector, dest_selector)`, each selector range-checked. Inserted with `ON CONFLICT DO
  NOTHING`, in ascending order, so two transactions cannot deadlock on it.
- **Foreign keys.** None: the selectors match `chains.selector` and `lane_contracts.remote_selector` by value. A lane
  can exist for a chain that is not indexed.
- **Indexes.** The primary key serves the lane list and the join to `messages`. `lanes_dest` on `(dest_selector)`: no
  reader in the code at this commit.
- **Written by** `lifecycle.Projector` (`finish`). **Read by** the API (the list of lanes is the union of these rows and
  the pairs in `lane_contracts`, [21.4](spec/ARCHITECTURE.md#214-lanes)) and the alert rules.
- **Leaves.** Not deleted.

#### `decode_failures`

The quarantine: a canonical log of an indexed contract that the decoder refused. The raw log stays in `raw_logs`; this row
records why, and with which version of the decoder, so that the log is tried again when the decoder changes
([20.7](spec/ARCHITECTURE.md#207-logs-that-cannot-be-decoded), [ADR 0016](adr/0016-quarantine-for-undecodable-logs.md)).
A decoded send whose source selector is not the chain's, and a commit report with a root wider than the service follows,
are quarantined too.

- **Key.** Primary key `(chain_id, block_hash, log_index)`, the raw log's identity. A log is quarantined once; a retry that
  fails again updates the row.
- **Foreign key.** `(chain_id, block_hash, log_index)` to `raw_logs`, `ON DELETE CASCADE`: when retention deletes a raw
  log, its quarantine row goes with it. `chain_id` has no key of its own to `chains`.
- **Checks.** `reason` in (`topics`, `layout`, `message_id`, `mismatch`, `value`, `chain_selector`, `root_span`);
  `decoder_version > 0`.
- **Indexes.**
  - `decode_failures_version` on `(chain_id, decoder_version)` and `decode_failures_requested` on `(chain_id) WHERE
    retry_requested`: the rows due for another try, those written by another decoder version or marked by `sentinel
    decode retry` (`selectRetryLogs`, `RetryLogs`).
  - `decode_failures_event` on `(chain_id, topic0)`: whether a chain holds a quarantined log of an execution event, in
    which case no message bound for it is judged late (the completeness queries in `internal/alert`, asserted).
- **Written by** `lifecycle.Projector` (insert on quarantine; delete when a log decodes on retry or its block is reverted)
  and `lifecycle.RequestRetry`. **Read by** the projector, the API and the alert rules.
- **Leaves.** Deleted when its block is reverted, when a retry decodes it, and with its raw log.

### Owned by `internal/incident`

#### `incidents`

An operational incident: a condition that needs attention, opened and resolved by the evaluator and by the indexer
([9.3](spec/ARCHITECTURE.md#93-incidents)).

- **Key and uniqueness.** Primary key `id`, generated. `incidents_one_open` is a unique index on `(kind, dedup_key) WHERE
  status = 'open'`: at most one incident is open per kind and key, so a condition that persists refreshes its incident
  instead of opening a new one on each evaluation. `incident.Store.Open` relies on it
  (`ON CONFLICT (kind, dedup_key) WHERE status = 'open' DO NOTHING`). An incident that opens again after it was resolved
  is a new row.
- **Checks.** `severity` and `peak_severity` in (`info`, `warning`, `critical`); `provenance` in (`observed`,
  `inferred`); `data_source` in (`live`, `simulated`); `(status = 'resolved') = (resolved_at IS NOT NULL)` and `(status
  = 'resolved') = (resolution IS NOT NULL)`, so a resolved incident always says when and how; `resolution` in (`cleared`,
  `expired`), which tells a condition that ended from evidence that aged out of a rule's horizon
  ([25.2](spec/ARCHITECTURE.md#252-the-evaluator)). `peak_severity` is the highest severity the incident has had, set
  when a refresh lowers the severity.
- **Foreign keys.** `chain_id` to `chains`, nullable.
- **Indexes.** `incidents_status_time` on `(status, opened_at DESC, id DESC)`: the API's list (`listIncidents` reads a
  bounded prefix of each status and merges them). `incidents_chain` on `(chain_id, opened_at DESC) WHERE chain_id IS NOT
  NULL`: incidents of one chain; the only chain filter in the code is in `listIncidents`, whose query also leads with
  status.
- **Written by** `incident.Store` (`Open`, `Resolve`), each in the caller's transaction. A new incident, a rise in
  severity and a resolution queue an outbox row in the same transaction; a refresh that does not raise the severity
  queues none. **Read by** the API, the alert rules (`openKeys`) and alert delivery. **Hint** `incident` on insert
  and on a change of status, severity, title, summary or evidence.
- **Leaves.** Kept.

### Owned by `internal/coord`

#### `leases`

Leases with fencing tokens ([9.1](spec/ARCHITECTURE.md#91-leases-and-fencing),
[ADR 0006](adr/0006-leases-with-fencing-tokens.md)). One row per named piece of work.

- **Key.** Primary key `name` (`ingest/<chain id>`, `alerts/evaluator`, `maintenance/retention`).
- **Check.** `fencing_token > 0`. The token only ever increases for a name, which holds because `Release` expires the row
  and leaves it, and `Acquire` and `Revoke` increment the token.
- **How it is used.** A holder proves it still holds the lease inside the transaction that does the protected write:
  `Leases.CheckFence` reads the row `FOR SHARE` and compares the holder and the token. The row lock makes a concurrent
  takeover wait until the checking transaction ends.
- **Indexes.** The primary key.
- **Written by** `coord.Leases` (`Acquire`, `Renew`, `Release`, `Revoke`). **Read by** `coord.Leases`.
- **Leaves.** Never deleted, so that a token never restarts.

#### `outbox`

The transactional outbox: a side effect (an alert) is written as a row in the transaction that causes it and delivered
afterwards, at least once ([9.2](spec/ARCHITECTURE.md#92-outbox),
[ADR 0007](adr/0007-transactional-outbox-for-alerts.md)).

- **Key and uniqueness.** Primary key `id`, generated. `UNIQUE (topic, dedup_key)` makes enqueueing idempotent:
  `Outbox.Enqueue` uses `ON CONFLICT (topic, dedup_key) DO NOTHING`, so a repeated transition, or a repeated routing of an
  incident message, creates nothing ([26](spec/ARCHITECTURE.md#26-alert-delivery)).
- **Checks.** `(locked_by IS NULL) = (locked_until IS NULL)`; `delivered_at IS NULL OR buried_at IS NULL`, so a message is
  not both delivered and buried; `attempts >= 0`.
- **Indexes.** `outbox_due` on `(topic, available_at, id) WHERE delivered_at IS NULL AND buried_at IS NULL`: the claim
  (`Outbox.Claim`, `FOR UPDATE SKIP LOCKED`, due and not locked) and the pending-count metric. There is no index on
  `delivered_at`: the retention delete selects delivered rows by that column.
- **Written by** `coord.Outbox` (`Enqueue`, `Claim`, `Ack`, `Retry`, `Bury`, `PruneOutbox`); `incident.Store` and the
  routing stage of alert delivery enqueue through it. **Read by** the delivery workers and the outbox metrics.
- **Leaves.** Delivered rows are deleted `OutboxRetention` after `delivered_at`. Buried rows are kept for inspection.

### Owned by `internal/store/migrate`

#### `schema_migrations`

`(version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP)`:
one row per applied migration. It is created by the runner with `CREATE TABLE IF NOT EXISTS` and is in neither
migration file. The checksum is what lets the runner and the start-up check detect an edited migration. `/readyz`
reads `max(version)`.

## Invariants the schema enforces

These hold because the database refuses to store anything else, whatever the code does.

| Invariant | Enforced by |
|---|---|
| A log is stored once per fork, so a replay cannot add a second row. | `raw_logs` primary key `(chain_id, block_hash, log_index)`; the same key on `message_sends`, `message_executions`; with `root_index` on `commit_roots` |
| At most one canonical block per height per chain. | unique index `blocks_canonical_height` |
| A chain has at most one live ingestion stream. | unique index `ingest_cursors_one_live` |
| A live stream has no end block, a back-fill stream has one; a stream is halted if and only if it has a halt kind. | `ingest_cursors` checks on `kind`/`to_block`, `status`/`halt_kind` |
| A row is canonical if and only if it was not orphaned. | `CHECK (canonical = (orphaned_at IS NULL))` on `blocks`, `raw_logs`, `message_sends`, `message_executions`, `commit_roots` |
| A row that is not canonical carries no fact (not final, not ready). | `CHECK (canonical OR NOT final)` on the three event tables; `CHECK (canonical OR NOT (final OR ready))` on `message_sends` |
| A send that is final is ready. | `CHECK (ready OR NOT final)` on `message_sends` |
| At most one incident is open per kind and key. | unique index `incidents_one_open` |
| A resolved incident has a resolution time and a resolution, and an open one has neither. | `incidents` checks on `status`, `resolved_at`, `resolution` |
| An alert is enqueued once per topic and key. | `outbox` `UNIQUE (topic, dedup_key)` |
| A message is not both delivered and buried. | `outbox` `CHECK (delivered_at IS NULL OR buried_at IS NULL)` |
| A reconciliation run recorded as a match found no difference. | `reconciliation_runs` `CHECK (outcome <> 'match' OR (missing = 0 AND extra = 0))` |
| The finality policy of a chain carries only the parameter of its mode. | `chains` `CHECK ((finality_mode = 'depth') = (finality_depth > 0))` and `CHECK (finality_mode = 'tag' OR finality_tag_offset = 0)` |
| A contract is supported if and only if it has no reason to be unsupported; a supported ramp has a family. | `contracts` `CHECK (supported = (unsupported_reason IS NULL))` and `CHECK (NOT supported OR role = 'router' OR family IS NOT NULL)` |
| A lane pair is unconfirmed if and only if it records the block that named it. | `lane_contracts` `CHECK (confirmed = (named_block_number IS NULL))` |
| A message summary has the evidence its state names (an `executed` state has a successful execution, a `committed` state has a commit, and so on). | the state checks on `messages` |
| A summary is never committed as a placeholder without a state. | deferred constraint trigger `messages_state_at_commit` |
| A fencing token is positive, and a lease row is never removed. | `leases` `CHECK (fencing_token > 0)`; no code path deletes a lease |
| A quarantine row refers to a raw log that exists, and goes when the raw log goes. | `decode_failures` foreign key with `ON DELETE CASCADE` |

## Change notifications

Triggers announce changes to the event stream so that the packages that write the tables know nothing of it
([28.6](spec/ARCHITECTURE.md#286-the-event-stream), [ADR 0019](adr/0019-event-stream-hints-over-listen-notify.md)). The
functions `notify_chain_hint`, `notify_reorg_hint`, `notify_incident_hint` and `notify_lane_hint` call `pg_notify` on the
channel `sentinel_events` with a small JSON payload. PostgreSQL delivers it only if the transaction commits, and once for
identical payloads of one transaction. The triggers:

| Table | Trigger | Fires on | Topic |
|---|---|---|---|
| `chain_state` | `chain_state_hint_insert`, `chain_state_hint_update` | insert; update of status, status reason, head, safe or finalized hash, verified number | `chain` |
| `provider_status` | `provider_status_hint` | insert, update, delete | `provider` |
| `ingest_cursors` | `ingest_cursors_hint_insert`, `ingest_cursors_hint_update` | insert; update of `next_block`, `status`, `filter_hash` | `sync` |
| `reorgs` | `reorgs_hint` | insert | `reorg` |
| `incidents` | `incidents_hint_insert`, `incidents_hint_update` | insert; update of status, severity, title, summary, evidence | `incident` |
| `lane_contracts` | `lane_contracts_hint_insert`, `_update`, `_delete` | insert, delete; update of `active`, `confirmed` or a status column | `lane` |

Message summaries are announced by the projector itself, one notification per lane and transaction (`messages` topic).

## What is not stored

From the specification and the columns above; each item is stated there, and none is a guess.

- **Latencies.** They are differences between stored times and are computed where they are shown
  ([22.2](spec/ARCHITECTURE.md#222-the-summary-row)).
- **Lateness and its flags.** `delayed`, `stalled` and `manual_execution_eligible`, and the assessment, are computed when
  a request is served, because they change as time passes without any event
  ([28.2](spec/ARCHITECTURE.md#282-messages-the-list), [ADR 0017](adr/0017-lateness-judged-when-read.md)). `reorged` is a
  stored mark of something observed.
- **The message body, decoded.** A send keeps the payload's length, the receiver, the fee and the token transfers, not the
  payload. The bytes of the log as emitted are in `raw_logs.data`, which is retained while the log is canonical
  ([20.1](spec/ARCHITECTURE.md#201-events) lists what the decoder produces).
- **Price updates** in a commit report are not decoded.
- **The block time of a cursor's position.** There is no lag in seconds for a stream, only in blocks
  ([28.5](spec/ARCHITECTURE.md#285-chains-providers-incidents)).
- **Secrets.** A webhook URL and a signing secret are named by environment variable in the configuration; a provider
  URL is named the same way or, for an endpoint without a key, written literally. The database stores none of them
  except the scheme and host of a provider URL, in `provider_status.host`
  ([29.1](spec/ARCHITECTURE.md#291-keys)).
- **A `verified` message state.** CCIP 2.0 verification leaves nothing on either chain before execution, so there is no
  such state to store ([ADR 0022](adr/0022-message-state-from-evidence.md)).
- **Anything the service did not read.** It stores no off-chain data of CCIP's networks and no key; it sends no
  transaction ([1 Scope](spec/ARCHITECTURE.md#1-scope)).
- **Data that retention removed.** Orphaned logs and event rows, matched reconciliation runs and delivered alerts are
  deleted after their retention periods ([9.4](spec/ARCHITECTURE.md#94-retention)).
