-- Foundation schema: the chain registry, the block window, raw logs,
-- ingestion cursors, reorganisation and reconciliation records, provider
-- health, incidents, leases and the transactional outbox.
--
-- Conventions
--   * Hashes and addresses are BYTEA with a length check, never hex text.
--   * EVM chain ids are BIGINT. CCIP chain selectors are unsigned 64-bit
--     values that exceed BIGINT, so they are NUMERIC(20,0) and cross the SQL
--     boundary as decimal text with an explicit cast.
--   * Every timestamp is TIMESTAMPTZ and is supplied by the application's
--     clock, not by now(), so that tests control time.
--   * Rows that a chain reorganisation invalidates are marked, not deleted:
--     "canonical = false" keeps the evidence of what was observed.

CREATE TABLE chains (
    chain_id            BIGINT        PRIMARY KEY CHECK (chain_id > 0),
    selector            NUMERIC(20,0) NOT NULL UNIQUE
                        CHECK (selector > 0 AND selector < 18446744073709551616),
    name                TEXT          NOT NULL UNIQUE,
    display_name        TEXT          NOT NULL,
    family              TEXT          NOT NULL DEFAULT 'evm' CHECK (family = 'evm'),
    network_type        TEXT          NOT NULL CHECK (network_type IN ('mainnet', 'testnet', 'local')),
    -- 'live' is a public blockchain network; 'simulated' is a local
    -- development chain or synthetic data. The API and dashboard label every
    -- chain-derived fact with this value.
    data_source         TEXT          NOT NULL CHECK (data_source IN ('live', 'simulated')),
    finality_mode       TEXT          NOT NULL CHECK (finality_mode IN ('tag', 'depth')),
    finality_depth      BIGINT        NOT NULL DEFAULT 0 CHECK (finality_depth >= 0),
    finality_tag_offset BIGINT        NOT NULL DEFAULT 0 CHECK (finality_tag_offset >= 0),
    safe_tag            BOOLEAN       NOT NULL DEFAULT FALSE,
    enabled             BOOLEAN       NOT NULL DEFAULT TRUE,
    updated_at          TIMESTAMPTZ   NOT NULL,
    -- A policy carries only the parameter of its mode.
    CHECK ((finality_mode = 'depth') = (finality_depth > 0)),
    CHECK (finality_mode = 'tag' OR finality_tag_offset = 0)
);

COMMENT ON TABLE chains IS
    'Registry of indexed chains. Written from configuration at start-up; configuration is the source of truth.';

-- One row per chain: where the chain is and how far the indexer has come.
CREATE TABLE chain_state (
    chain_id              BIGINT      PRIMARY KEY REFERENCES chains (chain_id),
    status                TEXT        NOT NULL
                          CHECK (status IN ('syncing', 'live', 'degraded', 'halted', 'unknown')),
    status_reason         TEXT,
    head_number           BIGINT      CHECK (head_number >= 0),
    head_hash             BYTEA       CHECK (octet_length(head_hash) = 32),
    head_time             TIMESTAMPTZ,
    head_observed_at      TIMESTAMPTZ,
    safe_number           BIGINT      CHECK (safe_number >= 0),
    safe_hash             BYTEA       CHECK (octet_length(safe_hash) = 32),
    finalized_number      BIGINT      CHECK (finalized_number >= 0),
    finalized_hash        BYTEA       CHECK (octet_length(finalized_hash) = 32),
    finalized_time        TIMESTAMPTZ,
    finalized_observed_at TIMESTAMPTZ,
    -- Highest block that was read again after it became final and found to
    -- match what is stored. NULL until the first reconciliation pass.
    verified_number       BIGINT      CHECK (verified_number >= 0),
    updated_at            TIMESTAMPTZ NOT NULL,
    CHECK ((head_number IS NULL) = (head_hash IS NULL)),
    CHECK ((safe_number IS NULL) = (safe_hash IS NULL)),
    CHECK ((finalized_number IS NULL) = (finalized_hash IS NULL))
);

-- The block window: the canonical blocks above the finalized block that the
-- indexer read data from, plus the anchor block of each range read. It exists
-- to detect reorganisations. It is sparse (not every header is stored) and it
-- is pruned as blocks become final. Because a block hash commits to all of the
-- block's ancestors, confirming that the newest stored block is still
-- canonical confirms the stored blocks below it. Orphaned blocks are kept,
-- marked non-canonical, until pruned.
CREATE TABLE blocks (
    chain_id    BIGINT      NOT NULL REFERENCES chains (chain_id),
    hash        BYTEA       NOT NULL CHECK (octet_length(hash) = 32),
    number      BIGINT      NOT NULL CHECK (number >= 0),
    parent_hash BYTEA       NOT NULL CHECK (octet_length(parent_hash) = 32),
    block_time  TIMESTAMPTZ NOT NULL,
    canonical   BOOLEAN     NOT NULL DEFAULT TRUE,
    observed_at TIMESTAMPTZ NOT NULL,
    orphaned_at TIMESTAMPTZ,
    PRIMARY KEY (chain_id, hash),
    CHECK (canonical = (orphaned_at IS NULL))
);

-- At most one canonical block per height: the database enforces the invariant
-- the reorganisation logic relies on.
CREATE UNIQUE INDEX blocks_canonical_height ON blocks (chain_id, number) WHERE canonical;
CREATE INDEX blocks_height ON blocks (chain_id, number);

-- Every log the indexer matched, on every fork it saw. The primary key is the
-- log's identity (block hash and index within the block), which makes inserts
-- idempotent: replaying a range after a crash stores nothing twice.
CREATE TABLE raw_logs (
    chain_id     BIGINT      NOT NULL REFERENCES chains (chain_id),
    block_hash   BYTEA       NOT NULL CHECK (octet_length(block_hash) = 32),
    log_index    INTEGER     NOT NULL CHECK (log_index >= 0),
    block_number BIGINT      NOT NULL CHECK (block_number >= 0),
    block_time   TIMESTAMPTZ NOT NULL,
    tx_hash      BYTEA       NOT NULL CHECK (octet_length(tx_hash) = 32),
    tx_index     INTEGER     NOT NULL CHECK (tx_index >= 0),
    address      BYTEA       NOT NULL CHECK (octet_length(address) = 20),
    topic0       BYTEA       CHECK (octet_length(topic0) = 32),
    topics       BYTEA[]     NOT NULL,
    data         BYTEA       NOT NULL,
    canonical    BOOLEAN     NOT NULL DEFAULT TRUE,
    source       TEXT        NOT NULL CHECK (source IN ('live', 'backfill', 'reconcile')),
    ingested_at  TIMESTAMPTZ NOT NULL,
    orphaned_at  TIMESTAMPTZ,
    PRIMARY KEY (chain_id, block_hash, log_index),
    CHECK (canonical = (orphaned_at IS NULL))
);

CREATE INDEX raw_logs_canonical_position ON raw_logs (chain_id, block_number, log_index) WHERE canonical;
CREATE INDEX raw_logs_canonical_event ON raw_logs (chain_id, address, topic0, block_number) WHERE canonical;
CREATE INDEX raw_logs_tx ON raw_logs (chain_id, tx_hash);
-- Retention deletes logs that are no longer canonical, oldest first (9.4).
CREATE INDEX raw_logs_orphaned_age ON raw_logs (orphaned_at, chain_id, block_number, log_index, block_hash) WHERE NOT canonical;

-- Ingestion progress. Each chain has one 'live' stream that follows the head,
-- and any number of bounded 'backfill' streams that cover history for a filter
-- that was added later. next_block is the first block not yet ingested, and it
-- moves in the same transaction that stores the logs of the blocks before it.
CREATE TABLE ingest_cursors (
    chain_id      BIGINT      NOT NULL REFERENCES chains (chain_id),
    stream        TEXT        NOT NULL,
    kind          TEXT        NOT NULL CHECK (kind IN ('live', 'backfill')),
    filter_hash   BYTEA       NOT NULL CHECK (octet_length(filter_hash) = 32),
    filter        JSONB       NOT NULL,
    from_block    BIGINT      NOT NULL CHECK (from_block >= 0),
    -- The block time of from_block. A live stream always has it: it is where
    -- the service's knowledge of the chain begins.
    from_block_time TIMESTAMPTZ,
    -- The block time of the chain's recorded head when the stream was
    -- created; NULL when no head was recorded then. A backfill stream reads
    -- blocks at or below that head, so no block of its range is newer.
    created_head_time TIMESTAMPTZ,
    to_block      BIGINT,
    next_block    BIGINT      NOT NULL,
    status        TEXT        NOT NULL CHECK (status IN ('active', 'complete', 'halted')),
    -- Why a halted stream halted, which decides how it resumes: 'range_failed'
    -- is retried by the engine at a slow interval and resumes on the first
    -- success; 'finality_violation' waits for an operator.
    halt_kind     TEXT        CHECK (halt_kind IN ('range_failed', 'finality_violation')),
    status_reason TEXT,
    created_at    TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (chain_id, stream),
    CHECK (next_block >= from_block),
    CHECK (to_block IS NULL OR to_block >= from_block),
    CHECK (to_block IS NULL OR next_block <= to_block + 1),
    CHECK ((kind = 'live') = (to_block IS NULL)),
    CHECK (kind <> 'live' OR from_block_time IS NOT NULL),
    CHECK ((status = 'halted') = (halt_kind IS NOT NULL))
);

CREATE UNIQUE INDEX ingest_cursors_one_live ON ingest_cursors (chain_id) WHERE kind = 'live';

-- Detected chain reorganisations. The block window is sparse, so the true
-- fork point lies between the surviving ancestor and the first orphaned block:
-- depth (old tip height minus ancestor height) is an upper bound on the number
-- of replaced blocks. ancestor_* is NULL only when the finalized block itself
-- was replaced and nothing stored survived.
CREATE TABLE reorgs (
    id              BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    chain_id        BIGINT      NOT NULL REFERENCES chains (chain_id),
    detected_at     TIMESTAMPTZ NOT NULL,
    ancestor_number BIGINT      CHECK (ancestor_number >= 0),
    ancestor_hash   BYTEA       CHECK (octet_length(ancestor_hash) = 32),
    old_tip_number  BIGINT      NOT NULL CHECK (old_tip_number >= 0),
    old_tip_hash    BYTEA       NOT NULL CHECK (octet_length(old_tip_hash) = 32),
    new_head_number BIGINT      NOT NULL CHECK (new_head_number >= 0),
    new_head_hash   BYTEA       NOT NULL CHECK (octet_length(new_head_hash) = 32),
    depth           BIGINT      NOT NULL CHECK (depth > 0),
    blocks_orphaned INTEGER     NOT NULL CHECK (blocks_orphaned >= 0),
    logs_orphaned   INTEGER     NOT NULL CHECK (logs_orphaned >= 0),
    beyond_finality BOOLEAN     NOT NULL DEFAULT FALSE,
    CHECK ((ancestor_number IS NULL) = (ancestor_hash IS NULL)),
    CHECK (beyond_finality OR ancestor_number IS NOT NULL)
);

CREATE INDEX reorgs_chain_time ON reorgs (chain_id, detected_at DESC, id DESC);
CREATE INDEX reorgs_time ON reorgs (detected_at DESC, id DESC);

-- Results of re-reading finalized block ranges and comparing them with what
-- is stored. A difference is repaired only when a second read confirms it;
-- when the two reads disagree nothing is changed and the pass is inconclusive.
CREATE TABLE reconciliation_runs (
    id             BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    chain_id       BIGINT      NOT NULL REFERENCES chains (chain_id),
    from_block     BIGINT      NOT NULL CHECK (from_block >= 0),
    to_block       BIGINT      NOT NULL,
    checked_at     TIMESTAMPTZ NOT NULL,
    outcome        TEXT        NOT NULL CHECK (outcome IN ('match', 'repaired', 'inconclusive')),
    logs_stored    INTEGER     NOT NULL CHECK (logs_stored >= 0),
    logs_refetched INTEGER     NOT NULL CHECK (logs_refetched >= 0),
    missing        INTEGER     NOT NULL CHECK (missing >= 0),
    extra          INTEGER     NOT NULL CHECK (extra >= 0),
    CHECK (to_block >= from_block),
    CHECK (outcome <> 'match' OR (missing = 0 AND extra = 0))
);

CREATE INDEX reconciliation_runs_chain_time ON reconciliation_runs (chain_id, checked_at DESC, id DESC);
-- Retention deletes matched runs, oldest first (9.4).
CREATE INDEX reconciliation_runs_match_age ON reconciliation_runs (checked_at, id) WHERE outcome = 'match';

-- Latest health snapshot per RPC provider, written by the process that uses
-- the provider so that any API replica can serve it.
CREATE TABLE provider_status (
    chain_id             BIGINT           NOT NULL REFERENCES chains (chain_id),
    name                 TEXT             NOT NULL,
    -- Scheme and host only. Paths, queries and credentials never reach the database.
    host                 TEXT             NOT NULL,
    state                TEXT             NOT NULL
                         CHECK (state IN ('healthy', 'degraded', 'rate_limited', 'circuit_open', 'unknown')),
    circuit              TEXT             NOT NULL CHECK (circuit IN ('closed', 'half_open', 'open')),
    latency_p50_ms       INTEGER          NOT NULL CHECK (latency_p50_ms >= 0),
    latency_p95_ms       INTEGER          NOT NULL CHECK (latency_p95_ms >= 0),
    success_rate         DOUBLE PRECISION NOT NULL CHECK (success_rate >= 0 AND success_rate <= 1),
    requests_per_minute  DOUBLE PRECISION NOT NULL CHECK (requests_per_minute >= 0),
    rate_limited         INTEGER          NOT NULL CHECK (rate_limited >= 0),
    consecutive_failures INTEGER          NOT NULL CHECK (consecutive_failures >= 0),
    head_number          BIGINT           CHECK (head_number >= 0),
    head_lag_blocks      BIGINT           CHECK (head_lag_blocks >= 0),
    supports_finalized   BOOLEAN          NOT NULL,
    last_success_at      TIMESTAMPTZ,
    last_error_kind      TEXT,
    last_error_message   TEXT,
    last_error_at        TIMESTAMPTZ,
    window_seconds       INTEGER          NOT NULL CHECK (window_seconds > 0),
    reporter             TEXT             NOT NULL,
    updated_at           TIMESTAMPTZ      NOT NULL,
    PRIMARY KEY (chain_id, name)
);

-- Operational incidents. At most one incident is open per (kind, dedup_key),
-- so a condition that persists updates its incident instead of opening a new
-- one on every evaluation.
CREATE TABLE incidents (
    id          BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind        TEXT        NOT NULL,
    dedup_key   TEXT        NOT NULL,
    severity    TEXT        NOT NULL CHECK (severity IN ('info', 'warning', 'critical')),
    -- The highest severity the incident has had, written when a refresh
    -- lowers the severity and only raised afterwards. NULL while the present
    -- severity is the highest. It decides which channels are told that the
    -- incident ended.
    peak_severity TEXT      CHECK (peak_severity IN ('info', 'warning', 'critical')),
    status      TEXT        NOT NULL CHECK (status IN ('open', 'resolved')),
    title       TEXT        NOT NULL,
    summary     TEXT        NOT NULL,
    -- 'observed': backed by evidence the service read itself.
    -- 'inferred': derived from observed facts by a documented rule.
    provenance  TEXT        NOT NULL CHECK (provenance IN ('observed', 'inferred')),
    data_source TEXT        NOT NULL CHECK (data_source IN ('live', 'simulated')),
    chain_id    BIGINT      REFERENCES chains (chain_id),
    lane_id     TEXT,
    message_id  BYTEA       CHECK (octet_length(message_id) = 32),
    evidence    JSONB       NOT NULL DEFAULT '[]'::jsonb,
    opened_at   TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ,
    -- Why a resolved incident was closed. 'cleared': the condition no longer
    -- holds. 'expired': it still held when its evidence grew older than the
    -- rule looks back; nothing was fixed.
    resolution  TEXT        CHECK (resolution IN ('cleared', 'expired')),
    CHECK ((status = 'resolved') = (resolved_at IS NOT NULL)),
    CHECK ((status = 'resolved') = (resolution IS NOT NULL))
);

CREATE UNIQUE INDEX incidents_one_open ON incidents (kind, dedup_key) WHERE status = 'open';
CREATE INDEX incidents_status_time ON incidents (status, opened_at DESC, id DESC);
CREATE INDEX incidents_chain ON incidents (chain_id, opened_at DESC) WHERE chain_id IS NOT NULL;

-- Leases with fencing tokens. fencing_token only ever increases for a name;
-- writers prove they still hold the lease by checking the token inside the
-- transaction that performs the protected write.
CREATE TABLE leases (
    name          TEXT        PRIMARY KEY,
    holder        TEXT        NOT NULL,
    fencing_token BIGINT      NOT NULL CHECK (fencing_token > 0),
    acquired_at   TIMESTAMPTZ NOT NULL,
    renewed_at    TIMESTAMPTZ NOT NULL,
    expires_at    TIMESTAMPTZ NOT NULL
);

-- Transactional outbox: side effects (alert notifications) are written in the
-- transaction that causes them and delivered afterwards, at least once.
CREATE TABLE outbox (
    id           BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic        TEXT        NOT NULL,
    dedup_key    TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,
    attempts     INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    locked_by    TEXT,
    locked_until TIMESTAMPTZ,
    last_error   TEXT,
    delivered_at TIMESTAMPTZ,
    buried_at    TIMESTAMPTZ,
    UNIQUE (topic, dedup_key),
    CHECK ((locked_by IS NULL) = (locked_until IS NULL)),
    CHECK (delivered_at IS NULL OR buried_at IS NULL)
);

CREATE INDEX outbox_due ON outbox (topic, available_at, id)
    WHERE delivered_at IS NULL AND buried_at IS NULL;
