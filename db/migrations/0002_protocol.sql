-- Protocol schema: the CCIP contracts each chain is indexed for, the events
-- decoded from their logs, the per-message summary computed from those
-- events, and the change notifications behind the API's event stream.
--
-- Conventions are those of 0001, and in addition:
--   * An event row is keyed like the raw log it was decoded from, so it
--     exists once per fork on which the event was seen and storing a log
--     twice changes nothing.
--   * Event rows carry no foreign key to raw_logs. Each kind of row is
--     retained by its own orphaned_at, and a summary has to be recomputed
--     when its event rows go, which a cascade would not do.
--   * A message summary is a function of the message's event rows and of
--     nothing else (created_at and updated_at apart). Whatever depends on
--     configuration or on the time of day is computed when it is read.

-- ---------------------------------------------------------------------------
-- Contracts and lanes
-- ---------------------------------------------------------------------------

-- Every CCIP contract found for a chain: its Router, and the OnRamps and
-- OffRamps the Router names or the operator configured. A contract that is
-- not supported is recorded, so that it can be reported, and is not indexed.
CREATE TABLE contracts (
    chain_id           BIGINT      NOT NULL REFERENCES chains (chain_id),
    address            BYTEA       NOT NULL CHECK (octet_length(address) = 20),
    role               TEXT        NOT NULL CHECK (role IN ('router', 'onramp', 'offramp')),
    -- The contract family, which decides the layout of its events. NULL for
    -- a Router and for a ramp whose family could not be established.
    family             TEXT        CHECK (family IN ('1.6', '2.0')),
    supported          BOOLEAN     NOT NULL,
    -- Why a contract is not read:
    --   older_version     a ramp of CCIP 1.5 or earlier. It carries messages
    --                     of another format and cannot execute one of the
    --                     families that are read.
    --   unknown_version   it reports a type or version that is not known.
    --   unreadable        typeAndVersion() failed or did not parse.
    --   selector_mismatch it names another chain selector than the one
    --                     configured for the chain it is on.
    -- While the Router names an OffRamp that is unsupported for any reason
    -- but the first, messages from that source are not judged late: they may
    -- be executed where the service cannot see it.
    unsupported_reason TEXT        CHECK (unsupported_reason IN
                           ('older_version', 'unknown_version', 'unreadable', 'selector_mismatch')),
    -- typeAndVersion() as the contract reported it; NULL when the call failed.
    type_and_version   TEXT,
    -- The contract this ramp asks about curses (getStaticConfig().rmnRemote).
    rmn_remote         BYTEA       CHECK (octet_length(rmn_remote) = 20),
    -- 1.6 OffRamp: permissionLessExecutionThresholdSeconds as last read, and
    -- the block it was read at. NULL: not known.
    manual_execution_threshold_seconds BIGINT CHECK (manual_execution_threshold_seconds >= 0),
    manual_execution_threshold_block   BIGINT CHECK (manual_execution_threshold_block >= 0),
    -- OnRamp: the FeeQuoter it asks for the fee of a send (the first field of
    -- getDynamicConfig()), as last read, when that contract reports itself as
    -- a FeeQuoter of a supported version. A send reverts unless the FeeQuoter
    -- has the destination enabled as well. NULL: not known.
    fee_quoter         BYTEA       CHECK (octet_length(fee_quoter) = 20),
    -- Router: the contract it asks about a global curse (getArmProxy()), as
    -- last read. NULL: not known.
    arm_proxy          BYTEA       CHECK (octet_length(arm_proxy) = 20),
    -- Router: the last read of its list of OffRamps (getOffRamps()) after
    -- which every pair it named was on record: the block the read was made
    -- at, that block's time, and the service's clock before the read began.
    -- The service knows nothing of an OffRamp the Router has named since, so
    -- it has seen the chain's executions only up to here. The record is void
    -- once reorgs holds a row detected at or after ramps_read_at whose
    -- ancestor lies below ramps_read_block_number. NULL: no such read yet.
    ramps_read_block_number BIGINT      CHECK (ramps_read_block_number >= 0),
    ramps_read_block_time   TIMESTAMPTZ,
    ramps_read_at           TIMESTAMPTZ,
    -- 'discovered' through the Router, or 'configured' by the operator.
    origin             TEXT        NOT NULL CHECK (origin IN ('discovered', 'configured')),
    first_seen_at      TIMESTAMPTZ NOT NULL,
    last_seen_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (chain_id, address),
    CHECK (supported = (unsupported_reason IS NULL)),
    CHECK (NOT supported OR role = 'router' OR family IS NOT NULL),
    CHECK ((manual_execution_threshold_seconds IS NULL) = (manual_execution_threshold_block IS NULL)),
    CHECK (fee_quoter IS NULL OR role = 'onramp'),
    CHECK (arm_proxy IS NULL OR role = 'router'),
    CHECK (ramps_read_block_number IS NULL OR role = 'router'),
    CHECK ((ramps_read_block_number IS NULL) = (ramps_read_block_time IS NULL)),
    CHECK ((ramps_read_block_number IS NULL) = (ramps_read_at IS NULL))
);

-- Which ramp serves which remote chain, and what the ramp last said about
-- that lane. One row per chain, role, remote chain and ramp: several OffRamps
-- can serve one source chain.
CREATE TABLE lane_contracts (
    chain_id            BIGINT        NOT NULL,
    role                TEXT          NOT NULL CHECK (role IN ('onramp', 'offramp')),
    -- The other chain of the lane: the destination for an OnRamp, the source
    -- for an OffRamp.
    remote_selector     NUMERIC(20,0) NOT NULL
                        CHECK (remote_selector > 0 AND remote_selector < 18446744073709551616),
    address             BYTEA         NOT NULL CHECK (octet_length(address) = 20),
    -- The Router named this pair at the last discovery. A pair it no longer
    -- names is kept: an execution can still arrive on an OffRamp afterwards.
    active              BOOLEAN       NOT NULL,
    -- Discovery reads the Router at the newest block, which can still be
    -- replaced. A pair is confirmed once the Router named it at a final
    -- block: in a read made at the chain's final block, or in the read that
    -- found it, when that read's block has become final with the same hash.
    -- Until then named_block is the block of the read that is still to be
    -- checked, and the pair's ramp is not followed. A pair the operator
    -- configured is confirmed from the start. A pair that was named only on
    -- a block that was replaced is deleted.
    confirmed           BOOLEAN       NOT NULL,
    named_block_number  BIGINT        CHECK (named_block_number >= 0),
    named_block_hash    BYTEA         CHECK (octet_length(named_block_hash) = 32),
    -- The status below is read only for watched pairs.
    watched             BOOLEAN       NOT NULL,
    -- The answers of the last status check, read at status_block_number, one
    -- column per contract that can stop the lane on this side:
    --   enabled             the ramp's own configuration for the remote chain
    --   fee_quoter_enabled  OnRamp side only: the ramp's FeeQuoter has the
    --                       destination enabled
    --   cursed              the ramp's RMN contract reports a curse on the
    --                       remote chain
    --   globally_cursed     the ramp's RMN contract reports a global curse
    --   router_cursed       the contract the Router asks reports a global
    --                       curse
    -- NULL means "not known": never read, or the call failed, with the reason
    -- in status_error. NULL is never to be taken for enabled or not cursed.
    enabled             BOOLEAN,
    fee_quoter_enabled  BOOLEAN,
    cursed              BOOLEAN,
    globally_cursed     BOOLEAN,
    router_cursed       BOOLEAN,
    status_block_number BIGINT        CHECK (status_block_number >= 0),
    status_checked_at   TIMESTAMPTZ,
    status_error        TEXT,
    first_seen_at       TIMESTAMPTZ   NOT NULL,
    last_seen_at        TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (chain_id, role, remote_selector, address),
    FOREIGN KEY (chain_id, address) REFERENCES contracts (chain_id, address),
    CHECK (status_block_number IS NULL OR status_checked_at IS NOT NULL),
    CHECK (fee_quoter_enabled IS NULL OR role = 'onramp'),
    CHECK ((named_block_number IS NULL) = (named_block_hash IS NULL)),
    CHECK (confirmed = (named_block_number IS NULL))
);

CREATE INDEX lane_contracts_remote ON lane_contracts (remote_selector);

-- One row per pair of source and destination chain for which an event was
-- stored. The projector locks a lane's row, in (source, destination) order,
-- before it matches commit roots with messages: under READ COMMITTED a
-- transaction that stores a root and one that creates a covered message
-- cannot see each other's rows and share no other row to wait on.
CREATE TABLE lanes (
    source_selector NUMERIC(20,0) NOT NULL
                    CHECK (source_selector > 0 AND source_selector < 18446744073709551616),
    dest_selector   NUMERIC(20,0) NOT NULL
                    CHECK (dest_selector > 0 AND dest_selector < 18446744073709551616),
    created_at      TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (source_selector, dest_selector)
);

CREATE INDEX lanes_dest ON lanes (dest_selector);

-- ---------------------------------------------------------------------------
-- Event rows
-- ---------------------------------------------------------------------------
--
-- Common columns:
--   canonical, orphaned_at  as on raw_logs.
--   final                   the block is at or below the chain's recorded
--                           finalized block.
--   observed_at, _source    the transaction that first stored the row.
-- A fact is the record of an observation and stands while the row is
-- canonical. Facts are cleared when a row stops being canonical, and a row
-- that becomes canonical again starts without them.

-- CCIPMessageSent, on the source chain.
CREATE TABLE message_sends (
    chain_id           BIGINT        NOT NULL REFERENCES chains (chain_id),
    block_hash         BYTEA         NOT NULL CHECK (octet_length(block_hash) = 32),
    log_index          INTEGER       NOT NULL CHECK (log_index >= 0),
    block_number       BIGINT        NOT NULL CHECK (block_number >= 0),
    block_time         TIMESTAMPTZ   NOT NULL,
    tx_hash            BYTEA         NOT NULL CHECK (octet_length(tx_hash) = 32),
    onramp             BYTEA         NOT NULL CHECK (octet_length(onramp) = 20),
    version            TEXT          NOT NULL CHECK (version IN ('1.6', '2.0')),
    message_id         BYTEA         NOT NULL CHECK (octet_length(message_id) = 32),
    -- The selector configured for chain_id; a send that names another source
    -- chain is quarantined, not stored.
    source_selector    NUMERIC(20,0) NOT NULL
                       CHECK (source_selector > 0 AND source_selector < 18446744073709551616),
    dest_selector      NUMERIC(20,0) NOT NULL
                       CHECK (dest_selector > 0 AND dest_selector < 18446744073709551616),
    -- FALSE for a 2.0 send whose packed message has a version the decoder
    -- does not know: the fields that come from the message body are NULL.
    body_decoded       BOOLEAN       NOT NULL,
    sequence_number    BIGINT        CHECK (sequence_number >= 0),
    sender             BYTEA         NOT NULL CHECK (octet_length(sender) = 20),
    -- As emitted, in the destination chain's own encoding.
    receiver           BYTEA,
    fee_token          BYTEA         NOT NULL CHECK (octet_length(fee_token) = 20),
    fee_amount         NUMERIC(78,0) NOT NULL CHECK (fee_amount >= 0),
    -- The finality the message asked for. finality_raw holds the four bytes
    -- of a 2.0 message; a 1.6 message always asks for 'finalized'.
    finality_mode      TEXT          NOT NULL CHECK (finality_mode IN ('finalized', 'safe', 'depth')),
    finality_depth     INTEGER       NOT NULL DEFAULT 0 CHECK (finality_depth BETWEEN 0 AND 65535),
    finality_raw       BYTEA         CHECK (octet_length(finality_raw) = 4),
    -- A JSON array of {sourcePool, sourceToken, destToken, receiver, amount,
    -- requestedAmount}: addresses in hex as emitted, amounts as decimal
    -- strings, a field the version does not carry left out.
    token_transfers    JSONB         NOT NULL DEFAULT '[]'::jsonb,
    payload_length     INTEGER       CHECK (payload_length >= 0),
    canonical          BOOLEAN       NOT NULL DEFAULT TRUE,
    orphaned_at        TIMESTAMPTZ,
    final              BOOLEAN       NOT NULL DEFAULT FALSE,
    -- The source-side condition the message asked for has been reached:
    -- which condition was met, and the recorded block that met it (the
    -- finalized or safe block, or the head for a depth). A send that is final
    -- is ready, so a statement that makes a send final makes it ready too.
    ready              BOOLEAN       NOT NULL DEFAULT FALSE,
    ready_by           TEXT          CHECK (ready_by IN ('finalized', 'safe', 'depth')),
    ready_block_number BIGINT        CHECK (ready_block_number >= 0),
    -- When the service recorded that, on two clocks: the block time of the
    -- chain's recorded head at that moment, and the service's own clock.
    ready_head_time    TIMESTAMPTZ,
    ready_observed_at  TIMESTAMPTZ,
    -- The moment lies between two consecutive recorded positions of the
    -- chain: the condition did not hold at the earlier one. Without it the
    -- send was already ready when the service first looked, and both times
    -- are upper bounds that may lie far above the true one.
    ready_witnessed    BOOLEAN       NOT NULL DEFAULT FALSE,
    observed_at        TIMESTAMPTZ   NOT NULL,
    observed_source    TEXT          NOT NULL CHECK (observed_source IN ('live', 'backfill', 'reconcile')),
    PRIMARY KEY (chain_id, block_hash, log_index),
    CHECK (canonical = (orphaned_at IS NULL)),
    CHECK (canonical OR NOT (final OR ready)),
    CHECK (ready = (ready_by IS NOT NULL)),
    CHECK (ready = (ready_block_number IS NOT NULL)),
    CHECK (ready = (ready_head_time IS NOT NULL)),
    CHECK (ready = (ready_observed_at IS NOT NULL)),
    CHECK (ready OR NOT ready_witnessed),
    CHECK (ready OR NOT final),
    CHECK ((finality_mode = 'depth') = (finality_depth > 0)),
    CHECK (body_decoded OR (sequence_number IS NULL AND receiver IS NULL AND payload_length IS NULL)),
    CHECK (NOT body_decoded OR (sequence_number IS NOT NULL AND receiver IS NOT NULL AND payload_length IS NOT NULL))
);

CREATE INDEX message_sends_message ON message_sends (message_id);
CREATE INDEX message_sends_tx ON message_sends (tx_hash);
-- What the next position of the chain can change.
CREATE INDEX message_sends_not_final ON message_sends (chain_id, block_number) WHERE canonical AND NOT final;
CREATE INDEX message_sends_not_ready ON message_sends (chain_id, block_number) WHERE canonical AND NOT ready;
CREATE INDEX message_sends_orphaned ON message_sends (orphaned_at) WHERE NOT canonical;
-- Sequence numbers a reorganisation took a send away from: a later send with
-- one of them is ready only when it is final, whatever it asked for.
CREATE INDEX message_sends_orphaned_sequence ON message_sends (chain_id, dest_selector, sequence_number)
    WHERE NOT canonical;

-- ExecutionStateChanged, on the destination chain: one row per attempt that
-- left a log.
CREATE TABLE message_executions (
    chain_id           BIGINT        NOT NULL REFERENCES chains (chain_id),
    block_hash         BYTEA         NOT NULL CHECK (octet_length(block_hash) = 32),
    log_index          INTEGER       NOT NULL CHECK (log_index >= 0),
    block_number       BIGINT        NOT NULL CHECK (block_number >= 0),
    block_time         TIMESTAMPTZ   NOT NULL,
    tx_hash            BYTEA         NOT NULL CHECK (octet_length(tx_hash) = 32),
    offramp            BYTEA         NOT NULL CHECK (octet_length(offramp) = 20),
    version            TEXT          NOT NULL CHECK (version IN ('1.6', '2.0')),
    message_id         BYTEA         NOT NULL CHECK (octet_length(message_id) = 32),
    source_selector    NUMERIC(20,0) NOT NULL
                       CHECK (source_selector > 0 AND source_selector < 18446744073709551616),
    -- The selector configured for chain_id.
    dest_selector      NUMERIC(20,0) NOT NULL
                       CHECK (dest_selector > 0 AND dest_selector < 18446744073709551616),
    sequence_number    BIGINT        NOT NULL CHECK (sequence_number >= 0),
    -- The event's state: 2 (success) is TRUE, 3 (failure) is FALSE. The
    -- contracts emit no other.
    success            BOOLEAN       NOT NULL,
    return_data        BYTEA         NOT NULL,
    -- 1.6 only: the Merkle leaf (not the message id) and the gas used.
    message_hash       BYTEA         CHECK (octet_length(message_hash) = 32),
    gas_used           NUMERIC(78,0) CHECK (gas_used >= 0),
    -- Details taken from the transaction that carried the event. They are
    -- fetched after ingestion, are optional everywhere, and never enter a
    -- summary. 'unavailable': the transaction could not be fetched.
    enrichment         TEXT          NOT NULL DEFAULT 'pending'
                       CHECK (enrichment IN ('pending', 'done', 'unavailable')),
    enrich_attempts    INTEGER       NOT NULL DEFAULT 0 CHECK (enrich_attempts >= 0),
    enrich_error       TEXT,
    -- When the next attempt to fetch the transaction is due; NULL means now.
    enrich_retry_at    TIMESTAMPTZ,
    enriched_at        TIMESTAMPTZ,
    tx_from            BYTEA         CHECK (octet_length(tx_from) = 20),
    tx_to              BYTEA         CHECK (octet_length(tx_to) = 20),
    tx_selector        BYTEA         CHECK (octet_length(tx_selector) = 4),
    -- 1.6: the call was manuallyExecute, not the DON's execute.
    manual             BOOLEAN,
    -- 2.0, when the transaction called the OffRamp directly: the verifier
    -- addresses passed in the call, and whether a gas limit was overridden.
    verifiers          BYTEA[],
    gas_limit_override BOOLEAN,
    canonical          BOOLEAN       NOT NULL DEFAULT TRUE,
    orphaned_at        TIMESTAMPTZ,
    final              BOOLEAN       NOT NULL DEFAULT FALSE,
    observed_at        TIMESTAMPTZ   NOT NULL,
    observed_source    TEXT          NOT NULL CHECK (observed_source IN ('live', 'backfill', 'reconcile')),
    PRIMARY KEY (chain_id, block_hash, log_index),
    CHECK (canonical = (orphaned_at IS NULL)),
    CHECK (canonical OR NOT final),
    CHECK ((enrichment = 'done') = (enriched_at IS NOT NULL))
);

CREATE INDEX message_executions_message ON message_executions (message_id);
CREATE INDEX message_executions_tx ON message_executions (tx_hash);
CREATE INDEX message_executions_not_final ON message_executions (chain_id, block_number)
    WHERE canonical AND NOT final;
-- Which sequence numbers of a source an OffRamp has attempted.
CREATE INDEX message_executions_sequence
    ON message_executions (chain_id, offramp, source_selector, sequence_number) WHERE canonical;
CREATE INDEX message_executions_enrich ON message_executions (chain_id, block_number, log_index)
    WHERE canonical AND enrichment = 'pending';
CREATE INDEX message_executions_orphaned ON message_executions (orphaned_at) WHERE NOT canonical;

-- The Merkle roots of CommitReportAccepted (CCIP 1.6), on the destination
-- chain: one row per root, because one log carries several. A root covers a
-- range of sequence numbers of one source chain and names no message.
CREATE TABLE commit_roots (
    chain_id        BIGINT        NOT NULL REFERENCES chains (chain_id),
    block_hash      BYTEA         NOT NULL CHECK (octet_length(block_hash) = 32),
    log_index       INTEGER       NOT NULL CHECK (log_index >= 0),
    -- Position within the log: the blessed roots first, then the unblessed.
    root_index      INTEGER       NOT NULL CHECK (root_index >= 0),
    block_number    BIGINT        NOT NULL CHECK (block_number >= 0),
    block_time      TIMESTAMPTZ   NOT NULL,
    tx_hash         BYTEA         NOT NULL CHECK (octet_length(tx_hash) = 32),
    offramp         BYTEA         NOT NULL CHECK (octet_length(offramp) = 20),
    -- The selector configured for chain_id.
    dest_selector   NUMERIC(20,0) NOT NULL
                    CHECK (dest_selector > 0 AND dest_selector < 18446744073709551616),
    source_selector NUMERIC(20,0) NOT NULL
                    CHECK (source_selector > 0 AND source_selector < 18446744073709551616),
    -- The OnRamp as emitted: 32 bytes, left-padded, for an EVM source; the
    -- source family's own encoding otherwise.
    onramp          BYTEA         NOT NULL,
    min_seq_nr      BIGINT        NOT NULL CHECK (min_seq_nr >= 0),
    max_seq_nr      BIGINT        NOT NULL,
    merkle_root     BYTEA         NOT NULL CHECK (octet_length(merkle_root) = 32),
    blessed         BOOLEAN       NOT NULL,
    canonical       BOOLEAN       NOT NULL DEFAULT TRUE,
    orphaned_at     TIMESTAMPTZ,
    final           BOOLEAN       NOT NULL DEFAULT FALSE,
    observed_at     TIMESTAMPTZ   NOT NULL,
    observed_source TEXT          NOT NULL CHECK (observed_source IN ('live', 'backfill', 'reconcile')),
    PRIMARY KEY (chain_id, block_hash, log_index, root_index),
    CHECK (max_seq_nr >= min_seq_nr),
    CHECK (canonical = (orphaned_at IS NULL)),
    CHECK (canonical OR NOT final)
);

-- The roots that cover a sequence number: max_seq_nr >= n, then filter on
-- min_seq_nr. Ranges of one lane do not overlap in normal operation.
CREATE INDEX commit_roots_cover ON commit_roots (dest_selector, source_selector, max_seq_nr) WHERE canonical;
-- The same lookup among the roots a reorganisation took back, which a
-- message's history still shows until retention deletes them.
CREATE INDEX commit_roots_orphaned_cover ON commit_roots (dest_selector, source_selector, max_seq_nr)
    WHERE NOT canonical;
CREATE INDEX commit_roots_tx ON commit_roots (tx_hash);
CREATE INDEX commit_roots_not_final ON commit_roots (chain_id, block_number) WHERE canonical AND NOT final;
CREATE INDEX commit_roots_time ON commit_roots (chain_id, block_time) WHERE canonical;
-- The canonical roots of one lane, oldest first: the candidates of the rule
-- that looks for committed messages nobody executed. Without the source
-- selector in the key, a destination with many sources reads the roots of
-- every one of them to find those of one.
CREATE INDEX commit_roots_lane_time ON commit_roots
    (chain_id, source_selector, block_time, block_hash, log_index, root_index) WHERE canonical;
CREATE INDEX commit_roots_orphaned ON commit_roots (orphaned_at) WHERE NOT canonical;

-- ---------------------------------------------------------------------------
-- The message summary
-- ---------------------------------------------------------------------------

-- One row per message id: what the API lists, filters and sorts. It is
-- computed from the message's event rows by one pure function and rewritten
-- under a row lock whenever one of them changes, in the transaction that
-- changes it. For each of the send, the commit root and the deciding
-- execution (the first success, or else the last failure) it holds where the
-- event is and when its block was produced.
CREATE TABLE messages (
    message_id          BYTEA         PRIMARY KEY CHECK (octet_length(message_id) = 32),
    -- NULL only in a placeholder: a row inserted so that it can be locked,
    -- and overwritten or deleted before the same transaction ends. The
    -- trigger below refuses to commit one.
    state               TEXT          CHECK (state IN ('sent', 'source_finalized', 'committed',
                                                       'failed', 'executed', 'orphaned')),
    version             TEXT          CHECK (version IN ('1.6', '2.0')),
    source_selector     NUMERIC(20,0)
                        CHECK (source_selector > 0 AND source_selector < 18446744073709551616),
    dest_selector       NUMERIC(20,0)
                        CHECK (dest_selector > 0 AND dest_selector < 18446744073709551616),
    sequence_number     BIGINT        CHECK (sequence_number >= 0),
    sender              BYTEA         CHECK (octet_length(sender) = 20),
    receiver            BYTEA,

    -- The send. All NULL when the send was not observed.
    send_chain_id       BIGINT        REFERENCES chains (chain_id),
    send_block_number   BIGINT,
    send_block_hash     BYTEA         CHECK (octet_length(send_block_hash) = 32),
    send_log_index      INTEGER,
    send_tx_hash        BYTEA         CHECK (octet_length(send_tx_hash) = 32),
    sent_at             TIMESTAMPTZ,
    onramp              BYTEA         CHECK (octet_length(onramp) = 20),
    finality_mode       TEXT          CHECK (finality_mode IN ('finalized', 'safe', 'depth')),
    finality_depth      INTEGER,
    source_final        BOOLEAN       NOT NULL DEFAULT FALSE,
    source_ready        BOOLEAN       NOT NULL DEFAULT FALSE,
    -- When the service recorded the send ready, on the source chain's clock
    -- and on its own, and whether it saw the send become ready (the columns
    -- of the same names on message_sends).
    source_ready_head_time   TIMESTAMPTZ,
    source_ready_observed_at TIMESTAMPTZ,
    source_ready_witnessed   BOOLEAN  NOT NULL DEFAULT FALSE,

    -- The first commit root that covers the message (CCIP 1.6).
    commit_chain_id     BIGINT        REFERENCES chains (chain_id),
    commit_block_number BIGINT,
    commit_block_hash   BYTEA         CHECK (octet_length(commit_block_hash) = 32),
    commit_log_index    INTEGER,
    commit_root_index   INTEGER,
    commit_tx_hash      BYTEA         CHECK (octet_length(commit_tx_hash) = 32),
    committed_at        TIMESTAMPTZ,
    commit_final        BOOLEAN       NOT NULL DEFAULT FALSE,

    -- The deciding execution, and the attempts.
    exec_chain_id       BIGINT        REFERENCES chains (chain_id),
    exec_block_number   BIGINT,
    exec_block_hash     BYTEA         CHECK (octet_length(exec_block_hash) = 32),
    exec_log_index      INTEGER,
    exec_tx_hash        BYTEA         CHECK (octet_length(exec_tx_hash) = 32),
    exec_time           TIMESTAMPTZ,
    exec_success        BOOLEAN,
    exec_final          BOOLEAN       NOT NULL DEFAULT FALSE,
    offramp             BYTEA         CHECK (octet_length(offramp) = 20),
    attempts            INTEGER       NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    failed_attempts     INTEGER       NOT NULL DEFAULT 0 CHECK (failed_attempts >= 0),
    first_attempt_at    TIMESTAMPTZ,
    last_attempt_at     TIMESTAMPTZ,

    -- At least one event row of the message is not canonical.
    reorged             BOOLEAN       NOT NULL DEFAULT FALSE,
    -- Things the protocol rules out and the fold saw anyway:
    -- 'duplicate_send', 'selector_mismatch', 'version_mismatch',
    -- 'multiple_success'.
    anomalies           TEXT[]        NOT NULL DEFAULT '{}',
    -- The block time of the send, or of the first attempt when the send was
    -- not observed. Lists are ordered by (ordering_time, message_id).
    ordering_time       TIMESTAMPTZ,
    created_at          TIMESTAMPTZ   NOT NULL,
    updated_at          TIMESTAMPTZ   NOT NULL,

    CHECK (state IS NULL OR (version IS NOT NULL AND source_selector IS NOT NULL
                             AND dest_selector IS NOT NULL AND ordering_time IS NOT NULL)),
    CHECK ((send_chain_id IS NULL) = (send_block_hash IS NULL)),
    CHECK ((send_chain_id IS NULL) = (sent_at IS NULL)),
    CHECK ((commit_chain_id IS NULL) = (commit_block_hash IS NULL)),
    CHECK ((commit_chain_id IS NULL) = (committed_at IS NULL)),
    CHECK ((exec_chain_id IS NULL) = (exec_block_hash IS NULL)),
    CHECK ((exec_chain_id IS NULL) = (exec_time IS NULL)),
    CHECK ((exec_chain_id IS NULL) = (exec_success IS NULL)),
    CHECK (failed_attempts <= attempts),
    CHECK (source_ready = (source_ready_head_time IS NOT NULL)),
    CHECK (source_ready = (source_ready_observed_at IS NOT NULL)),
    CHECK (source_ready OR NOT source_ready_witnessed),
    CHECK (source_ready OR NOT source_final),
    -- The state is the highest that has evidence, and it has that evidence.
    CHECK (state IS NULL OR state <> 'executed' OR exec_success IS TRUE),
    CHECK (state IS NULL OR state <> 'failed' OR exec_success IS FALSE),
    CHECK (state IS NULL OR state <> 'committed' OR commit_chain_id IS NOT NULL),
    CHECK (state IS NULL OR state NOT IN ('sent', 'source_finalized', 'committed') OR send_chain_id IS NOT NULL),
    CHECK (state IS NULL OR state <> 'source_finalized' OR source_ready),
    CHECK (state IS NULL OR state <> 'sent' OR NOT source_ready)
);

-- Lists, newest or oldest first: all messages, those of a lane (and, by its
-- leading column, of a source chain), and those of a destination chain.
CREATE INDEX messages_order ON messages (ordering_time, message_id);
CREATE INDEX messages_lane_order ON messages (source_selector, dest_selector, ordering_time, message_id);
CREATE INDEX messages_dest_order ON messages (dest_selector, ordering_time, message_id);
CREATE INDEX messages_sender_order ON messages (sender, ordering_time, message_id);
CREATE INDEX messages_receiver_order ON messages (receiver, ordering_time, message_id);
CREATE INDEX messages_state_order ON messages (state, ordering_time, message_id);
CREATE INDEX messages_version_order ON messages (version, ordering_time, message_id);
CREATE INDEX messages_updated ON messages (updated_at, message_id);
-- The few messages a reorganisation touched, for the filter on that flag.
CREATE INDEX messages_reorged ON messages (ordering_time, message_id) WHERE reorged;
-- Messages seen on the canonical chain and not yet executed, oldest first per
-- lane: what the lateness filters read.
CREATE INDEX messages_pending ON messages (dest_selector, source_selector, ordering_time, message_id)
    WHERE state IN ('sent', 'source_finalized', 'committed', 'failed');
-- What the detection rules select, per lane and oldest first: ready messages
-- that are not executed, by the time the lateness clock started, and failed
-- messages, by the time of the failure.
CREATE INDEX messages_ready_pending
    ON messages (source_selector, dest_selector, source_ready_head_time, message_id)
    WHERE source_ready AND state IN ('source_finalized', 'committed', 'failed');
CREATE INDEX messages_failed ON messages (source_selector, dest_selector, exec_time, message_id)
    WHERE state = 'failed';
-- The 1.6 messages a commit root covers.
CREATE INDEX messages_sequence ON messages (dest_selector, source_selector, sequence_number)
    WHERE version = '1.6';
CREATE INDEX messages_commit_tx ON messages (commit_tx_hash) WHERE commit_tx_hash IS NOT NULL;
-- Latency statistics over a window: a message counts in the window in which
-- the later end of the measured interval falls. The indexes lead with the
-- lane; statistics over all lanes are computed lane by lane.
CREATE INDEX messages_executed ON messages (source_selector, dest_selector, exec_time)
    WHERE state = 'executed';
-- The flag comes before the time so that the messages whose readiness was
-- witnessed and those whose readiness was not are each one range of a lane.
CREATE INDEX messages_ready_seen
    ON messages (source_selector, dest_selector, source_ready_witnessed, source_ready_head_time)
    WHERE source_ready;
CREATE INDEX messages_committed ON messages (source_selector, dest_selector, committed_at)
    WHERE committed_at IS NOT NULL;

-- A placeholder must not survive its transaction. The check is deferred to
-- commit, is queued only for rows written without a state, and looks at the
-- row as it is then: folded (a state), deleted (no row), or forgotten (an
-- error, and the transaction does not commit).
CREATE FUNCTION messages_require_state() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM messages WHERE message_id = NEW.message_id AND state IS NULL) THEN
        RAISE EXCEPTION 'message % would be committed without a state', encode(NEW.message_id, 'hex')
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER messages_state_at_commit
    AFTER INSERT OR UPDATE ON messages
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    WHEN (NEW.state IS NULL)
    EXECUTE FUNCTION messages_require_state();

-- ---------------------------------------------------------------------------
-- Logs that could not be decoded
-- ---------------------------------------------------------------------------

-- A canonical log of an indexed contract that the decoder refused. The raw
-- log stays in raw_logs; this row records why, and with which version of the
-- decoder, so that it is tried again when the decoder changes.
CREATE TABLE decode_failures (
    chain_id        BIGINT      NOT NULL,
    block_hash      BYTEA       NOT NULL CHECK (octet_length(block_hash) = 32),
    log_index       INTEGER     NOT NULL CHECK (log_index >= 0),
    block_number    BIGINT      NOT NULL CHECK (block_number >= 0),
    address         BYTEA       NOT NULL CHECK (octet_length(address) = 20),
    topic0          BYTEA       CHECK (octet_length(topic0) = 32),
    reason          TEXT        NOT NULL
                    CHECK (reason IN ('topics', 'layout', 'message_id', 'mismatch', 'value', 'chain_selector',
                                      'root_span')),
    detail          TEXT        NOT NULL,
    decoder_version INTEGER     NOT NULL CHECK (decoder_version > 0),
    -- An operator asked for the log to be decoded again, whatever version
    -- refused it. Cleared when it has been tried.
    retry_requested BOOLEAN     NOT NULL DEFAULT FALSE,
    first_failed_at TIMESTAMPTZ NOT NULL,
    last_failed_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (chain_id, block_hash, log_index),
    FOREIGN KEY (chain_id, block_hash, log_index)
        REFERENCES raw_logs (chain_id, block_hash, log_index) ON DELETE CASCADE
);

CREATE INDEX decode_failures_version ON decode_failures (chain_id, decoder_version);
CREATE INDEX decode_failures_requested ON decode_failures (chain_id) WHERE retry_requested;
-- Whether a chain holds a quarantined log of a given event: while it holds
-- one of an execution event, no message bound for it is judged late.
CREATE INDEX decode_failures_event ON decode_failures (chain_id, topic0);

-- ---------------------------------------------------------------------------
-- Change notifications
-- ---------------------------------------------------------------------------
--
-- The API's event stream tells clients that something changed, never what
-- the new value is. The transaction that makes a change announces it with
-- pg_notify on channel 'sentinel_events'; PostgreSQL delivers the
-- notification if and only if the transaction commits, and delivers identical
-- payloads of one transaction once. The tables of 0001 announce through the
-- triggers below, so the packages that write them know nothing of the stream.
-- Message summaries are announced by the projector itself, one notification
-- per lane and transaction.

CREATE FUNCTION notify_chain_hint() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    chain BIGINT;
BEGIN
    IF TG_OP = 'DELETE' THEN
        chain := OLD.chain_id;
    ELSE
        chain := NEW.chain_id;
    END IF;
    PERFORM pg_notify('sentinel_events', json_build_object('topic', TG_ARGV[0], 'chainId', chain)::text);
    RETURN NULL;
END;
$$;

CREATE FUNCTION notify_reorg_hint() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('sentinel_events',
        json_build_object('topic', 'reorg', 'id', NEW.id, 'chainId', NEW.chain_id)::text);
    RETURN NULL;
END;
$$;

CREATE FUNCTION notify_incident_hint() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('sentinel_events', json_build_object('topic', 'incident', 'id', NEW.id)::text);
    RETURN NULL;
END;
$$;

CREATE FUNCTION notify_lane_hint() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    pair lane_contracts%ROWTYPE;
BEGIN
    IF TG_OP = 'DELETE' THEN
        pair := OLD;
    ELSE
        pair := NEW;
    END IF;
    PERFORM pg_notify('sentinel_events',
        json_build_object('topic', 'lane', 'chainId', pair.chain_id, 'role', pair.role,
                          'remote', pair.remote_selector::text)::text);
    RETURN NULL;
END;
$$;

CREATE TRIGGER chain_state_hint_insert AFTER INSERT ON chain_state
    FOR EACH ROW EXECUTE FUNCTION notify_chain_hint('chain');
CREATE TRIGGER chain_state_hint_update AFTER UPDATE ON chain_state
    FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status
          OR OLD.status_reason IS DISTINCT FROM NEW.status_reason
          OR OLD.head_hash IS DISTINCT FROM NEW.head_hash
          OR OLD.safe_hash IS DISTINCT FROM NEW.safe_hash
          OR OLD.finalized_hash IS DISTINCT FROM NEW.finalized_hash
          OR OLD.verified_number IS DISTINCT FROM NEW.verified_number)
    EXECUTE FUNCTION notify_chain_hint('chain');

CREATE TRIGGER provider_status_hint AFTER INSERT OR UPDATE OR DELETE ON provider_status
    FOR EACH ROW EXECUTE FUNCTION notify_chain_hint('provider');

CREATE TRIGGER ingest_cursors_hint_insert AFTER INSERT ON ingest_cursors
    FOR EACH ROW EXECUTE FUNCTION notify_chain_hint('sync');
CREATE TRIGGER ingest_cursors_hint_update AFTER UPDATE ON ingest_cursors
    FOR EACH ROW
    WHEN (OLD.next_block IS DISTINCT FROM NEW.next_block
          OR OLD.status IS DISTINCT FROM NEW.status
          OR OLD.filter_hash IS DISTINCT FROM NEW.filter_hash)
    EXECUTE FUNCTION notify_chain_hint('sync');

CREATE TRIGGER reorgs_hint AFTER INSERT ON reorgs
    FOR EACH ROW EXECUTE FUNCTION notify_reorg_hint();

CREATE TRIGGER incidents_hint_insert AFTER INSERT ON incidents
    FOR EACH ROW EXECUTE FUNCTION notify_incident_hint();
CREATE TRIGGER incidents_hint_update AFTER UPDATE ON incidents
    FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status
          OR OLD.severity IS DISTINCT FROM NEW.severity
          OR OLD.title IS DISTINCT FROM NEW.title
          OR OLD.summary IS DISTINCT FROM NEW.summary
          OR OLD.evidence IS DISTINCT FROM NEW.evidence)
    EXECUTE FUNCTION notify_incident_hint();

CREATE TRIGGER lane_contracts_hint_insert AFTER INSERT ON lane_contracts
    FOR EACH ROW EXECUTE FUNCTION notify_lane_hint();
CREATE TRIGGER lane_contracts_hint_update AFTER UPDATE ON lane_contracts
    FOR EACH ROW
    WHEN (OLD.active IS DISTINCT FROM NEW.active
          OR OLD.confirmed IS DISTINCT FROM NEW.confirmed
          OR OLD.enabled IS DISTINCT FROM NEW.enabled
          OR OLD.fee_quoter_enabled IS DISTINCT FROM NEW.fee_quoter_enabled
          OR OLD.cursed IS DISTINCT FROM NEW.cursed
          OR OLD.globally_cursed IS DISTINCT FROM NEW.globally_cursed
          OR OLD.router_cursed IS DISTINCT FROM NEW.router_cursed
          OR OLD.status_error IS DISTINCT FROM NEW.status_error)
    EXECUTE FUNCTION notify_lane_hint();
CREATE TRIGGER lane_contracts_hint_delete AFTER DELETE ON lane_contracts
    FOR EACH ROW EXECUTE FUNCTION notify_lane_hint();
