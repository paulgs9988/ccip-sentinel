/**
 * Generated from api/openapi.yaml by `npm run generate:api`. Do not edit by hand.
 */

export interface paths {
    "/api/v1/meta": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Get service build and runtime information */
        get: operations["getMeta"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/chains": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List chains */
        get: operations["listChains"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/chains/{chainSelector}": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Get one chain */
        get: operations["getChain"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/providers": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List RPC provider health */
        get: operations["listProviders"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/sync": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List sync streams */
        get: operations["listSyncStreams"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/reorgs": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List detected reorgs */
        get: operations["listReorgs"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/reconciliations": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List reconciliation runs */
        get: operations["listReconciliations"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/incidents": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List incidents */
        get: operations["listIncidents"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/incidents/{incidentId}": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Get one incident */
        get: operations["getIncident"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/healthz": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Liveness probe */
        get: operations["getLiveness"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/readyz": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Readiness probe */
        get: operations["getReadiness"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/metrics": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Prometheus metrics */
        get: operations["getMetrics"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/lanes": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List lanes */
        get: operations["listLanes"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/messages": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List and search messages */
        get: operations["listMessages"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/messages/{messageId}": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Get one message with timeline and events */
        get: operations["getMessage"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/stats/overview": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Get headline statistics */
        get: operations["getStatsOverview"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/stats/latency": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Get latency distribution */
        get: operations["getStatsLatency"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/alerts/rules": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List alert rules */
        get: operations["listAlertRules"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/v1/stream": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Subscribe to change hints (Server-Sent Events)
         * @description Server-Sent Events stream of change hints. Each event has an SSE event: name and a JSON data: payload (see x-sse-events for the payload schema of each event name). Delivery is best-effort: events may be dropped or repeated, so clients must treat them as hints to refetch through the REST endpoints rather than as a source of truth. A heartbeat comment line is sent every 15 seconds to keep the connection open.
         */
        get: operations["streamEvents"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
}
export type webhooks = Record<string, never>;
export interface components {
    schemas: {
        /**
         * @description Where the data comes from. live: read from a public blockchain network. simulated: a local development chain or synthetic data.
         * @enum {string}
         */
        DataSource: "live" | "simulated";
        /**
         * @description Mix of data sources currently served: only live, only simulated, both, or no data yet.
         * @enum {string}
         */
        DataMode: "live" | "simulated" | "mixed" | "empty";
        /**
         * @description observed: backed by on-chain evidence the service read itself. inferred: derived by a documented rule from observed facts.
         * @enum {string}
         */
        Provenance: "observed" | "inferred";
        /**
         * @description Severity of an incident or alert rule.
         * @enum {string}
         */
        Severity: "info" | "warning" | "critical";
        /**
         * Format: date-time
         * @description RFC 3339 timestamp in UTC.
         * @example 2026-01-15T12:00:00Z
         */
        Timestamp: string;
        /**
         * @description Chainlink CCIP chain selector: a 64-bit unsigned integer encoded as a decimal string because it exceeds the JavaScript safe integer range.
         * @example 5009297550715157269
         */
        ChainSelector: string;
        /**
         * @description Non-negative integer amount in base units, encoded as a decimal string to avoid precision loss.
         * @example 1000000
         */
        DecimalString: string;
        /**
         * @description 32-byte hash as a lowercase 0x-prefixed hex string.
         * @example 0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
         */
        Hash32: string;
        /**
         * @description EVM address as a lowercase 0x-prefixed hex string (20 bytes).
         * @example 0x1111111111111111111111111111111111111111
         */
        EvmAddress: string;
        /**
         * @description Lowercase 0x-prefixed hex bytes. Used for addresses that may belong to a non-EVM chain.
         * @example 0x1111111111111111111111111111111111111111
         */
        HexBytes: string;
        /**
         * @description Lane identifier of the form {sourceSelector}-{destSelector}.
         * @example 5009297550715157269-4949039107694359620
         */
        LaneId: string;
        /** @description Error response following RFC 9457 (problem details for HTTP APIs). */
        Problem: {
            /**
             * Format: uri-reference
             * @description URI reference identifying the problem type; about:blank when there is no more specific type.
             */
            type: string;
            /** @description Short human-readable summary of the problem type. */
            title: string;
            /** @description HTTP status code. */
            status: number;
            /** @description Human-readable explanation specific to this occurrence. */
            detail?: string;
            /**
             * Format: uri-reference
             * @description URI reference identifying this occurrence of the problem.
             */
            instance?: string;
            /** @description Request id; matches the X-Request-Id response header. */
            requestId: string;
        };
        /** @description A block as seen by the service. */
        BlockPointer: {
            /**
             * Format: int64
             * @description Block number.
             */
            number: number;
            hash: components["schemas"]["Hash32"];
            timestamp: components["schemas"]["Timestamp"];
            observedAt: components["schemas"]["Timestamp"];
        };
        /** @description A block identified by number and hash. */
        BlockRef: {
            /**
             * Format: int64
             * @description Block number.
             */
            number: number;
            hash: components["schemas"]["Hash32"];
        };
        /** @description Reference to a chain, possibly one this service does not index. */
        ChainRef: {
            selector: components["schemas"]["ChainSelector"];
            /** @description Chain slug, for example ethereum-mainnet. */
            name: string;
            /** @description Human-readable chain name. */
            displayName: string;
            /**
             * Format: int64
             * @description EVM chain id, when known.
             */
            chainId?: number;
            dataSource: components["schemas"]["DataSource"];
            /** @description Whether this service indexes the chain; false for a counterparty chain known only by selector. */
            indexed: boolean;
        };
        /** @description A labelled fact supporting a conclusion. */
        Evidence: {
            /** @description What the value is. */
            label: string;
            /** @description The value, rendered as text. */
            value: string;
            /**
             * Format: uri-reference
             * @description Optional link to the related API resource or explorer page.
             */
            href?: string;
        };
        /** @description Build and runtime information about the service. */
        Meta: {
            /** @description Service name. */
            name: string;
            /** @description Service version. */
            version: string;
            /** @description Source commit the binary was built from. */
            commit: string;
            builtAt: components["schemas"]["Timestamp"];
            startedAt: components["schemas"]["Timestamp"];
            dataMode: components["schemas"]["DataMode"];
            /** @description Non-affiliation notice. */
            notice: string;
            /** @description Major version of this API, for example v1. */
            apiVersion: string;
        };
        /** @description How finality is determined for a chain. */
        FinalityPolicy: {
            /**
             * @description tag: use a finality block tag. depth: use a fixed number of confirmations.
             * @enum {string}
             */
            mode: "tag" | "depth";
            /**
             * Format: int64
             * @description Confirmation depth in blocks; present when mode is depth. The final block is the head minus this many blocks.
             */
            depth?: number;
            /**
             * Format: int64
             * @description Blocks subtracted from the height of the finalized tag as a safety margin; present when mode is tag and the offset is not zero.
             */
            tagOffset?: number;
            /** @description Whether the chain serves a meaningful safe block tag. */
            safeTag: boolean;
            /** @description Where this policy comes from, for example a documentation page or a node configuration file. */
            source?: string;
        };
        /** @description How far indexing has progressed on a chain. */
        IngestProgress: {
            /**
             * Format: int64
             * @description Next block number to be indexed.
             */
            nextBlock: number;
            /**
             * Format: int64
             * @description Blocks between the head and the indexed position.
             */
            lagBlocks: number;
            /** @description Seconds between head block time and indexed position. */
            lagSeconds: number;
        };
        /** @description An EVM chain known to the service. */
        Chain: {
            /**
             * Format: int64
             * @description EVM chain id.
             */
            chainId: number;
            selector: components["schemas"]["ChainSelector"];
            /** @description Chain slug. */
            name: string;
            /** @description Human-readable chain name. */
            displayName: string;
            /**
             * @description Chain family.
             * @enum {string}
             */
            family: "evm";
            /**
             * @description Kind of network.
             * @enum {string}
             */
            networkType: "mainnet" | "testnet" | "local";
            dataSource: components["schemas"]["DataSource"];
            /** @description Whether indexing is enabled for this chain. */
            enabled: boolean;
            finality: components["schemas"]["FinalityPolicy"];
            /**
             * @description Indexing status.
             * @enum {string}
             */
            status: "syncing" | "live" | "degraded" | "halted" | "unknown";
            /** @description Why the status is not live, when applicable. */
            statusReason?: string;
            head?: components["schemas"]["BlockPointer"];
            /** @description Block the safe tag points at; present when the chain serves one. */
            safe?: components["schemas"]["BlockRef"];
            finalized?: components["schemas"]["BlockPointer"];
            /**
             * Format: int64
             * @description Highest block that was read again after it became final and found to match what is stored. Absent until the first reconciliation pass.
             */
            verifiedThrough?: number;
            ingest: components["schemas"]["IngestProgress"];
            /**
             * Format: int64
             * @description Providers currently healthy.
             */
            providersHealthy: number;
            /**
             * Format: int64
             * @description Providers configured.
             */
            providersTotal: number;
            lastReorgAt?: components["schemas"]["Timestamp"];
            updatedAt: components["schemas"]["Timestamp"];
        };
        /** @description All chains known to the service. */
        ChainList: {
            items: components["schemas"]["Chain"][];
        };
        /** @description Request latency percentiles in milliseconds. */
        LatencyMs: {
            /** @description Median latency in milliseconds. */
            p50: number;
            /** @description 95th percentile latency in milliseconds. */
            p95: number;
        };
        /** @description The most recent provider error. */
        ProviderError: {
            /**
             * @description Error classification.
             * @enum {string}
             */
            kind: "unknown" | "transient" | "rate_limited" | "range_too_large" | "response_too_large" | "not_found" | "unsupported" | "inconsistent" | "invalid_request" | "fatal";
            /** @description Sanitized error message; never contains keys or URLs with secrets. */
            message: string;
            at: components["schemas"]["Timestamp"];
        };
        /** @description Health of one RPC provider for one chain. */
        Provider: {
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description EVM chain id.
             */
            chainId: number;
            dataSource: components["schemas"]["DataSource"];
            /** @description Provider name from configuration. */
            name: string;
            /** @description Scheme and host only; never a path or key. */
            host: string;
            /**
             * @description Overall provider state.
             * @enum {string}
             */
            state: "healthy" | "degraded" | "rate_limited" | "circuit_open" | "unknown";
            /**
             * @description Circuit breaker state.
             * @enum {string}
             */
            circuit: "closed" | "half_open" | "open";
            latencyMs: components["schemas"]["LatencyMs"];
            /** @description Fraction of successful requests in the window, 0 to 1. */
            successRate: number;
            /** @description Request rate over the window. */
            requestsPerMinute: number;
            /**
             * Format: int64
             * @description Rate-limit responses in the window.
             */
            rateLimitedCount: number;
            /**
             * Format: int64
             * @description Failures since the last success.
             */
            consecutiveFailures: number;
            /**
             * Format: int64
             * @description Latest block number reported by the provider.
             */
            headNumber?: number;
            /**
             * Format: int64
             * @description Blocks behind the best known head.
             */
            headLagBlocks?: number;
            /** @description Whether the provider supports the finalized block tag. */
            supportsFinalizedTag: boolean;
            lastSuccessAt?: components["schemas"]["Timestamp"];
            lastError?: components["schemas"]["ProviderError"];
            /** @description Window in seconds that the rates cover. */
            windowSeconds: number;
            updatedAt: components["schemas"]["Timestamp"];
        };
        /** @description Providers, optionally filtered by chain. */
        ProviderList: {
            items: components["schemas"]["Provider"][];
        };
        /** @description One indexing stream (live tail or historical backfill) for a chain. */
        SyncStream: {
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description EVM chain id.
             */
            chainId: number;
            dataSource: components["schemas"]["DataSource"];
            /** @description Stream name. */
            stream: string;
            /**
             * @description Stream kind.
             * @enum {string}
             */
            kind: "live" | "backfill";
            /**
             * Format: int64
             * @description First block of the range.
             */
            fromBlock: number;
            /**
             * Format: int64
             * @description Last block of the range; null for a live stream.
             */
            toBlock: number | null;
            /**
             * Format: int64
             * @description Next block to process.
             */
            nextBlock: number;
            /**
             * @description Stream status.
             * @enum {string}
             */
            status: "active" | "complete" | "halted";
            /** @description Progress from 0 to 100; null for a live stream. */
            percent: number | null;
            /** @description Current throughput; null when unknown. */
            blocksPerSecond: number | null;
            /** @description Estimated seconds to completion; null when unknown. */
            etaSeconds: number | null;
            updatedAt: components["schemas"]["Timestamp"];
        };
        /** @description Sync streams, optionally filtered by chain. */
        SyncStreamList: {
            items: components["schemas"]["SyncStream"][];
        };
        /** @description A detected chain reorganisation: a block the indexer had stored is no longer on the canonical chain. */
        Reorg: {
            /** @description Reorg id. */
            id: string;
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description EVM chain id.
             */
            chainId: number;
            dataSource: components["schemas"]["DataSource"];
            detectedAt: components["schemas"]["Timestamp"];
            /**
             * Format: int64
             * @description Upper bound on the number of blocks replaced: the height of the old tip minus the height of the surviving ancestor. The indexer does not store every block header, so the exact fork point between the two is not known.
             */
            depth: number;
            /** @description Newest block the indexer had stored that is still canonical. Absent only when beyondFinality is true and no stored block survived. */
            ancestor?: components["schemas"]["BlockRef"];
            /** @description Newest block the indexer had stored before the reorganisation. */
            oldTip: components["schemas"]["BlockRef"];
            /** @description Head of the chain when the reorganisation was detected. */
            newHead: components["schemas"]["BlockRef"];
            /**
             * Format: int64
             * @description Stored blocks that were marked non-canonical.
             */
            blocksOrphaned: number;
            /**
             * Format: int64
             * @description Stored logs that were marked non-canonical.
             */
            logsOrphaned: number;
            /** @description Whether a block the indexer had recorded as final was replaced. Ingestion of the chain halts when this happens. */
            beyondFinality: boolean;
        };
        /** @description A page of reorgs, newest first. */
        ReorgPage: {
            items: components["schemas"]["Reorg"][];
            /** @description Opaque cursor for the next page; null when there are no more items. */
            nextCursor: string | null;
        };
        /** @description A run that re-fetched a block range and compared it with stored logs. */
        ReconciliationRun: {
            /** @description Run id. */
            id: string;
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description EVM chain id.
             */
            chainId: number;
            dataSource: components["schemas"]["DataSource"];
            /**
             * Format: int64
             * @description First block checked.
             */
            fromBlock: number;
            /**
             * Format: int64
             * @description Last block checked.
             */
            toBlock: number;
            checkedAt: components["schemas"]["Timestamp"];
            /**
             * Format: int64
             * @description Logs held in the database for the range.
             */
            logsStored: number;
            /**
             * Format: int64
             * @description Logs returned by the chain for the range.
             */
            logsRefetched: number;
            /**
             * Format: int64
             * @description Logs on chain but not stored.
             */
            missing: number;
            /**
             * Format: int64
             * @description Logs stored but not on chain.
             */
            extra: number;
            /**
             * @description match: the stored logs equal the chain. repaired: a difference was confirmed by a second read and repaired. inconclusive: two reads disagreed, nothing was changed and the range will be read again.
             * @enum {string}
             */
            outcome: "match" | "repaired" | "inconclusive";
        };
        /** @description A page of reconciliation runs, newest first. */
        ReconciliationPage: {
            items: components["schemas"]["ReconciliationRun"][];
            /** @description Opaque cursor for the next page; null when there are no more items. */
            nextCursor: string | null;
        };
        /**
         * @description Kind of incident or alert rule.
         * @enum {string}
         */
        IncidentKind: "provider_outage" | "all_providers_down" | "chain_halted" | "head_stalled" | "ingest_lag" | "deep_reorg" | "reorg_beyond_finality" | "reconciliation_mismatch" | "lane_stalled" | "message_stalled" | "message_failed" | "message_delayed";
        /** @description A detected problem, open or resolved. */
        Incident: {
            /** @description Incident id. */
            id: string;
            kind: components["schemas"]["IncidentKind"];
            severity: components["schemas"]["Severity"];
            /**
             * @description Incident status.
             * @enum {string}
             */
            status: "open" | "resolved";
            /** @description Short title. */
            title: string;
            /** @description One or two sentences describing the problem. */
            summary: string;
            provenance: components["schemas"]["Provenance"];
            dataSource: components["schemas"]["DataSource"];
            chainSelector?: components["schemas"]["ChainSelector"];
            laneId?: components["schemas"]["LaneId"];
            messageId?: components["schemas"]["Hash32"];
            openedAt: components["schemas"]["Timestamp"];
            updatedAt: components["schemas"]["Timestamp"];
            resolvedAt?: components["schemas"]["Timestamp"];
            /** @description Facts supporting the incident. */
            evidence: components["schemas"]["Evidence"][];
        };
        /** @description A page of incidents, newest first. */
        IncidentPage: {
            items: components["schemas"]["Incident"][];
            /** @description Opaque cursor for the next page; null when there are no more items. */
            nextCursor: string | null;
        };
        /** @description Liveness probe result. */
        Liveness: {
            /**
             * @description Always ok when the process is serving.
             * @enum {string}
             */
            status: "ok";
        };
        /** @description One readiness check. */
        ReadinessCheck: {
            /** @description Check name. */
            name: string;
            /** @description Whether the check passed. */
            ok: boolean;
            /** @description Optional detail. */
            detail?: string;
        };
        /** @description Readiness probe result. */
        Readiness: {
            /**
             * @description Overall readiness.
             * @enum {string}
             */
            status: "ready" | "not_ready";
            /** @description Individual checks. */
            checks: components["schemas"]["ReadinessCheck"][];
        };
        /** @description A deployed contract. */
        ContractRef: {
            address: components["schemas"]["HexBytes"];
            /** @description Value reported by the contract typeAndVersion function. */
            typeAndVersion: string;
        };
        /** @description Message statistics for a lane over a window. */
        LaneStats: {
            /** @description Window the statistics cover. */
            windowSeconds: number;
            /**
             * Format: int64
             * @description Messages sent in the window.
             */
            messages: number;
            /**
             * Format: int64
             * @description Messages not yet executed.
             */
            pending: number;
            /**
             * Format: int64
             * @description Messages whose execution failed.
             */
            failed: number;
            /** @description Median end-to-end seconds. */
            p50Seconds?: number;
            /** @description 95th percentile end-to-end seconds. */
            p95Seconds?: number;
        };
        /** @description A one-way route between two chains. Provisional. */
        Lane: {
            id: components["schemas"]["LaneId"];
            source: components["schemas"]["ChainRef"];
            dest: components["schemas"]["ChainRef"];
            dataSource: components["schemas"]["DataSource"];
            /** @description Whether the lane is indexed. */
            enabled: boolean;
            onRamp?: components["schemas"]["ContractRef"];
            offRamp?: components["schemas"]["ContractRef"];
            stats: components["schemas"]["LaneStats"];
        };
        /** @description All lanes. */
        LaneList: {
            items: components["schemas"]["Lane"][];
        };
        /**
         * @description Lifecycle state of a message. Provisional.
         * @enum {string}
         */
        MessageState: "sent" | "source_finalized" | "committed" | "executed" | "failed";
        /**
         * @description Condition flag on a message.
         * @enum {string}
         */
        MessageFlag: "delayed" | "stalled" | "manual_execution_eligible" | "reorged";
        /** @description Summary of a cross-chain message. Provisional. Deliberately without additionalProperties:false so that MessageDetail can extend it with allOf. */
        MessageSummary: {
            messageId: components["schemas"]["Hash32"];
            source: components["schemas"]["ChainRef"];
            dest: components["schemas"]["ChainRef"];
            laneId: components["schemas"]["LaneId"];
            dataSource: components["schemas"]["DataSource"];
            /**
             * Format: int64
             * @description Sequence number within the lane.
             */
            sequenceNumber: number;
            state: components["schemas"]["MessageState"];
            stateProvenance: components["schemas"]["Provenance"];
            /** @description Condition flags. */
            flags: components["schemas"]["MessageFlag"][];
            sender: components["schemas"]["HexBytes"];
            receiver: components["schemas"]["HexBytes"];
            sentAt: components["schemas"]["Timestamp"];
            sourceTxHash: components["schemas"]["Hash32"];
            destTxHash?: components["schemas"]["Hash32"];
            /**
             * Format: int64
             * @description Number of token transfers.
             */
            tokenTransferCount: number;
            /** @description Seconds since the message was sent. */
            ageSeconds: number;
            /** @description Seconds from send to execution; present once executed. */
            endToEndSeconds?: number;
            updatedAt: components["schemas"]["Timestamp"];
        };
        /** @description A page of messages. */
        MessagePage: {
            items: components["schemas"]["MessageSummary"][];
            /** @description Opaque cursor for the next page; null when there are no more items. */
            nextCursor: string | null;
        };
        /** @description A token moved by a message. */
        TokenTransfer: {
            token: components["schemas"]["HexBytes"];
            amount: components["schemas"]["DecimalString"];
        };
        /** @description A documented rule used to derive an inferred fact. */
        InferenceRule: {
            /** @description Rule id. */
            id: string;
            /** @description What the rule concludes and why. */
            description: string;
            /** @description Observed facts the rule used. */
            inputs: components["schemas"]["Evidence"][];
        };
        /**
         * @description Stage of the message lifecycle.
         * @enum {string}
         */
        TimelineStage: "sent" | "source_finalized" | "committed" | "executed";
        /** @description One stage in a message timeline. */
        TimelineEntry: {
            stage: components["schemas"]["TimelineStage"];
            /**
             * @description Status of the stage.
             * @enum {string}
             */
            status: "done" | "pending" | "expected" | "failed" | "skipped";
            provenance: components["schemas"]["Provenance"];
            at?: components["schemas"]["Timestamp"];
            chainSelector?: components["schemas"]["ChainSelector"];
            txHash?: components["schemas"]["Hash32"];
            /**
             * Format: int64
             * @description Block number.
             */
            blockNumber?: number;
            /**
             * Format: int64
             * @description Log index within the block.
             */
            logIndex?: number;
            /** @description Human-readable explanation. */
            detail: string;
            rule?: components["schemas"]["InferenceRule"];
        };
        /** @description A raw on-chain event backing a message. */
        EventRef: {
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description Block number.
             */
            blockNumber: number;
            blockHash: components["schemas"]["Hash32"];
            txHash: components["schemas"]["Hash32"];
            /**
             * Format: int64
             * @description Log index within the block.
             */
            logIndex: number;
            contract: components["schemas"]["EvmAddress"];
            /** @description Event name. */
            eventName: string;
            /** @description Whether the event is on the canonical chain (false if reorged out). */
            canonical: boolean;
        };
        /** @description Inferred deadlines for the remaining stages. */
        Expectations: {
            sourceFinalityBy?: components["schemas"]["Timestamp"];
            commitBy?: components["schemas"]["Timestamp"];
            executionBy?: components["schemas"]["Timestamp"];
            /** @description Ids of the inference rules that produced the expectations. */
            ruleIds: string[];
        };
        /** @description Properties MessageDetail adds to MessageSummary. */
        MessageDetailExtras: {
            feeToken: components["schemas"]["HexBytes"];
            feeAmount: components["schemas"]["DecimalString"];
            /**
             * Format: int64
             * @description Length of the message data in bytes.
             */
            dataLength: number;
            /** @description Tokens moved. */
            tokenTransfers: components["schemas"]["TokenTransfer"][];
            /** @description Lifecycle stages in order. */
            timeline: components["schemas"]["TimelineEntry"][];
            /** @description Underlying on-chain events. */
            events: components["schemas"]["EventRef"][];
            expectations?: components["schemas"]["Expectations"];
        };
        /** @description Full detail of a message: every MessageSummary property plus fee, transfers, timeline and events. Provisional. */
        MessageDetail: components["schemas"]["MessageSummary"] & components["schemas"]["MessageDetailExtras"];
        /** @description Messages in a state. */
        StateCount: {
            state: components["schemas"]["MessageState"];
            /**
             * Format: int64
             * @description Number of messages.
             */
            count: number;
        };
        /** @description Headline numbers over a window. */
        Overview: {
            /** @description Window covered. */
            windowSeconds: number;
            dataMode: components["schemas"]["DataMode"];
            /**
             * Format: int64
             * @description Messages sent in the window.
             */
            messagesTotal: number;
            /** @description Counts per state. */
            byState: components["schemas"]["StateCount"][];
            /**
             * Format: int64
             * @description Messages not yet executed.
             */
            pending: number;
            /**
             * Format: int64
             * @description Failed messages.
             */
            failed: number;
            /**
             * Format: int64
             * @description Stalled messages.
             */
            stalled: number;
            /**
             * Format: int64
             * @description Open incidents.
             */
            openIncidents: number;
            /**
             * Format: int64
             * @description Chains with status live.
             */
            chainsLive: number;
            /**
             * Format: int64
             * @description Chains known.
             */
            chainsTotal: number;
        };
        /**
         * @description Latency stage measured.
         * @enum {string}
         */
        LatencyStage: "source_finality" | "commit" | "execution" | "end_to_end";
        /** @description Latency percentiles in seconds; null when the sample is empty. */
        Percentiles: {
            /** @description p50 latency in seconds. */
            p50: number | null;
            /** @description p90 latency in seconds. */
            p90: number | null;
            /** @description p95 latency in seconds. */
            p95: number | null;
            /** @description p99 latency in seconds. */
            p99: number | null;
        };
        /** @description A cumulative histogram bucket. */
        HistogramBucket: {
            /** @description Upper bound in seconds (less than or equal). */
            leSeconds: number;
            /**
             * Format: int64
             * @description Cumulative count of samples at or below the bound.
             */
            count: number;
        };
        /** @description Latency distribution for a stage. Provisional. */
        LatencyStats: {
            /** @description Window covered. */
            windowSeconds: number;
            stage: components["schemas"]["LatencyStage"];
            sourceSelector?: components["schemas"]["ChainSelector"];
            destSelector?: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description Samples in the window.
             */
            count: number;
            percentiles: components["schemas"]["Percentiles"];
            /** @description Cumulative buckets in ascending order of leSeconds. */
            histogram: components["schemas"]["HistogramBucket"][];
        };
        /** @description A configured alert rule. Provisional. */
        AlertRule: {
            /** @description Rule id. */
            id: string;
            kind: components["schemas"]["IncidentKind"];
            /** @description What the rule watches. */
            description: string;
            severity: components["schemas"]["Severity"];
            /** @description Whether the rule is active. */
            enabled: boolean;
            /** @description Threshold in seconds, or null when the rule has none. */
            thresholdSeconds: number | null;
            /** @description Notification channel names only; never URLs or secrets. */
            channels: string[];
        };
        /** @description All alert rules. */
        AlertRuleList: {
            items: components["schemas"]["AlertRule"][];
        };
        /** @description Payload of the chain.updated event. */
        ChainUpdatedEvent: {
            chainSelector: components["schemas"]["ChainSelector"];
            at: components["schemas"]["Timestamp"];
        };
        /** @description Payload of the provider.updated event. */
        ProviderUpdatedEvent: {
            chainSelector: components["schemas"]["ChainSelector"];
            /** @description Provider name. */
            name: string;
            at: components["schemas"]["Timestamp"];
        };
        /** @description Payload of the sync.updated event. */
        SyncUpdatedEvent: {
            chainSelector: components["schemas"]["ChainSelector"];
            /** @description Stream name. */
            stream: string;
            at: components["schemas"]["Timestamp"];
        };
        /** @description Payload of the reorg.detected event. */
        ReorgDetectedEvent: {
            chainSelector: components["schemas"]["ChainSelector"];
            /** @description Reorg id. */
            reorgId: string;
            /**
             * Format: int64
             * @description Reorg depth.
             */
            depth: number;
            at: components["schemas"]["Timestamp"];
        };
        /** @description Payload of the incident.updated event. */
        IncidentUpdatedEvent: {
            /** @description Incident id. */
            incidentId: string;
            /**
             * @description Incident status.
             * @enum {string}
             */
            status: "open" | "resolved";
            at: components["schemas"]["Timestamp"];
        };
        /** @description Payload of the message.updated event. */
        MessageUpdatedEvent: {
            messageId: components["schemas"]["Hash32"];
            state: components["schemas"]["MessageState"];
            at: components["schemas"]["Timestamp"];
        };
    };
    responses: {
        /** @description Invalid query parameter. */
        BadRequest: {
            headers: {
                "X-Request-Id": components["headers"]["XRequestId"];
                [name: string]: unknown;
            };
            content: {
                /**
                 * @example {
                 *       "type": "about:blank",
                 *       "title": "Bad Request",
                 *       "status": 400,
                 *       "detail": "limit must be between 1 and 200.",
                 *       "instance": "/api/v1/chains",
                 *       "requestId": "req-0123456789"
                 *     }
                 */
                "application/problem+json": components["schemas"]["Problem"];
            };
        };
        /** @description Resource not found. */
        NotFound: {
            headers: {
                "X-Request-Id": components["headers"]["XRequestId"];
                [name: string]: unknown;
            };
            content: {
                /**
                 * @example {
                 *       "type": "about:blank",
                 *       "title": "Not Found",
                 *       "status": 404,
                 *       "detail": "No such resource.",
                 *       "instance": "/api/v1/chains",
                 *       "requestId": "req-0123456789"
                 *     }
                 */
                "application/problem+json": components["schemas"]["Problem"];
            };
        };
        /** @description Unexpected error. */
        Error: {
            headers: {
                "X-Request-Id": components["headers"]["XRequestId"];
                [name: string]: unknown;
            };
            content: {
                /**
                 * @example {
                 *       "type": "about:blank",
                 *       "title": "Internal Server Error",
                 *       "status": 500,
                 *       "detail": "An unexpected error occurred.",
                 *       "instance": "/api/v1/chains",
                 *       "requestId": "req-0123456789"
                 *     }
                 */
                "application/problem+json": components["schemas"]["Problem"];
            };
        };
    };
    parameters: {
        /** @description Chain selector. */
        ChainSelectorPath: components["schemas"]["ChainSelector"];
        /** @description Only items for this chain. */
        ChainSelectorQuery: components["schemas"]["ChainSelector"];
        /** @description Maximum items per page. */
        Limit: number;
        /** @description Opaque cursor from a previous response nextCursor. */
        Cursor: string;
        /** @description Incident id. */
        IncidentId: string;
        /** @description Message id. */
        MessageId: components["schemas"]["Hash32"];
    };
    requestBodies: never;
    headers: {
        /** @description Unique id of this request, for support and log correlation. */
        XRequestId: string;
    };
    pathItems: never;
}
export type $defs = Record<string, never>;
export interface operations {
    getMeta: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Service metadata. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "name": "ccip-sentinel",
                     *       "version": "0.1.0",
                     *       "commit": "abc1234",
                     *       "builtAt": "2026-01-15T12:00:00Z",
                     *       "startedAt": "2026-01-15T12:00:30Z",
                     *       "dataMode": "live",
                     *       "notice": "CCIP Sentinel is an independent open-source project and is not affiliated with Chainlink Labs.",
                     *       "apiVersion": "v1"
                     *     }
                     */
                    "application/json": components["schemas"]["Meta"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    listChains: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description All chains. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "chainId": 1,
                     *           "selector": "5009297550715157269",
                     *           "name": "ethereum-mainnet",
                     *           "displayName": "Ethereum Mainnet",
                     *           "family": "evm",
                     *           "networkType": "mainnet",
                     *           "dataSource": "live",
                     *           "enabled": true,
                     *           "finality": {
                     *             "mode": "tag",
                     *             "safeTag": true,
                     *             "source": "Ethereum proof-of-stake finality, as reported by the node's finalized block tag"
                     *           },
                     *           "status": "live",
                     *           "head": {
                     *             "number": 21000000,
                     *             "hash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                     *             "timestamp": "2026-01-15T12:00:00Z",
                     *             "observedAt": "2026-01-15T12:00:00Z"
                     *           },
                     *           "finalized": {
                     *             "number": 20999936,
                     *             "hash": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                     *             "timestamp": "2026-01-15T11:50:00Z",
                     *             "observedAt": "2026-01-15T11:50:05Z"
                     *           },
                     *           "verifiedThrough": 20999900,
                     *           "ingest": {
                     *             "nextBlock": 21000001,
                     *             "lagBlocks": 0,
                     *             "lagSeconds": 1.5
                     *           },
                     *           "providersHealthy": 2,
                     *           "providersTotal": 3,
                     *           "updatedAt": "2026-01-15T12:00:00Z"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["ChainList"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    getChain: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Chain selector. */
                chainSelector: components["parameters"]["ChainSelectorPath"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The chain. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "chainId": 1,
                     *       "selector": "5009297550715157269",
                     *       "name": "ethereum-mainnet",
                     *       "displayName": "Ethereum Mainnet",
                     *       "family": "evm",
                     *       "networkType": "mainnet",
                     *       "dataSource": "live",
                     *       "enabled": true,
                     *       "finality": {
                     *         "mode": "tag",
                     *         "safeTag": true,
                     *         "source": "Ethereum proof-of-stake finality, as reported by the node's finalized block tag"
                     *       },
                     *       "status": "live",
                     *       "head": {
                     *         "number": 21000000,
                     *         "hash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                     *         "timestamp": "2026-01-15T12:00:00Z",
                     *         "observedAt": "2026-01-15T12:00:00Z"
                     *       },
                     *       "finalized": {
                     *         "number": 20999936,
                     *         "hash": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                     *         "timestamp": "2026-01-15T11:50:00Z",
                     *         "observedAt": "2026-01-15T11:50:05Z"
                     *       },
                     *       "verifiedThrough": 20999900,
                     *       "ingest": {
                     *         "nextBlock": 21000001,
                     *         "lagBlocks": 0,
                     *         "lagSeconds": 1.5
                     *       },
                     *       "providersHealthy": 2,
                     *       "providersTotal": 3,
                     *       "updatedAt": "2026-01-15T12:00:00Z"
                     *     }
                     */
                    "application/json": components["schemas"]["Chain"];
                };
            };
            404: components["responses"]["NotFound"];
            default: components["responses"]["Error"];
        };
    };
    listProviders: {
        parameters: {
            query?: {
                /** @description Only items for this chain. */
                chainSelector?: components["parameters"]["ChainSelectorQuery"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Providers. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "chainSelector": "5009297550715157269",
                     *           "chainId": 1,
                     *           "dataSource": "live",
                     *           "name": "primary-rpc",
                     *           "host": "https://rpc.example.com",
                     *           "state": "healthy",
                     *           "circuit": "closed",
                     *           "latencyMs": {
                     *             "p50": 80,
                     *             "p95": 240
                     *           },
                     *           "successRate": 0.998,
                     *           "requestsPerMinute": 120,
                     *           "rateLimitedCount": 0,
                     *           "consecutiveFailures": 0,
                     *           "headNumber": 21000000,
                     *           "headLagBlocks": 0,
                     *           "supportsFinalizedTag": true,
                     *           "lastSuccessAt": "2026-01-15T12:00:00Z",
                     *           "lastError": {
                     *             "kind": "transient",
                     *             "message": "connection reset by peer",
                     *             "at": "2026-01-15T11:55:00Z"
                     *           },
                     *           "windowSeconds": 300,
                     *           "updatedAt": "2026-01-15T12:00:00Z"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["ProviderList"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    listSyncStreams: {
        parameters: {
            query?: {
                /** @description Only items for this chain. */
                chainSelector?: components["parameters"]["ChainSelectorQuery"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Sync streams. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "chainSelector": "5009297550715157269",
                     *           "chainId": 1,
                     *           "dataSource": "live",
                     *           "stream": "live",
                     *           "kind": "live",
                     *           "fromBlock": 20990000,
                     *           "toBlock": null,
                     *           "nextBlock": 21000001,
                     *           "status": "active",
                     *           "percent": null,
                     *           "blocksPerSecond": 0.08,
                     *           "etaSeconds": null,
                     *           "updatedAt": "2026-01-15T12:00:00Z"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["SyncStreamList"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    listReorgs: {
        parameters: {
            query?: {
                /** @description Only items for this chain. */
                chainSelector?: components["parameters"]["ChainSelectorQuery"];
                /** @description Maximum items per page. */
                limit?: components["parameters"]["Limit"];
                /** @description Opaque cursor from a previous response nextCursor. */
                cursor?: components["parameters"]["Cursor"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description A page of reorgs. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "id": "reorg-001",
                     *           "chainSelector": "5009297550715157269",
                     *           "chainId": 1,
                     *           "dataSource": "live",
                     *           "detectedAt": "2026-01-15T12:00:00Z",
                     *           "depth": 2,
                     *           "ancestor": {
                     *             "number": 20999990,
                     *             "hash": "0x1111111111111111111111111111111111111111111111111111111111111111"
                     *           },
                     *           "oldTip": {
                     *             "number": 20999992,
                     *             "hash": "0x2222222222222222222222222222222222222222222222222222222222222222"
                     *           },
                     *           "newHead": {
                     *             "number": 20999993,
                     *             "hash": "0x3333333333333333333333333333333333333333333333333333333333333333"
                     *           },
                     *           "blocksOrphaned": 2,
                     *           "logsOrphaned": 4,
                     *           "beyondFinality": false
                     *         }
                     *       ],
                     *       "nextCursor": null
                     *     }
                     */
                    "application/json": components["schemas"]["ReorgPage"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    listReconciliations: {
        parameters: {
            query?: {
                /** @description Only items for this chain. */
                chainSelector?: components["parameters"]["ChainSelectorQuery"];
                /** @description Maximum items per page. */
                limit?: components["parameters"]["Limit"];
                /** @description Opaque cursor from a previous response nextCursor. */
                cursor?: components["parameters"]["Cursor"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description A page of reconciliation runs. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "id": "recon-001",
                     *           "chainSelector": "5009297550715157269",
                     *           "chainId": 1,
                     *           "dataSource": "live",
                     *           "fromBlock": 20999000,
                     *           "toBlock": 20999999,
                     *           "checkedAt": "2026-01-15T12:00:00Z",
                     *           "logsStored": 120,
                     *           "logsRefetched": 120,
                     *           "missing": 0,
                     *           "extra": 0,
                     *           "outcome": "match"
                     *         }
                     *       ],
                     *       "nextCursor": "eyJvIjoxfQ"
                     *     }
                     */
                    "application/json": components["schemas"]["ReconciliationPage"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    listIncidents: {
        parameters: {
            query?: {
                /** @description Only incidents with this status. */
                status?: "open" | "resolved";
                /** @description Only incidents with this severity. */
                severity?: components["schemas"]["Severity"];
                /** @description Only items for this chain. */
                chainSelector?: components["parameters"]["ChainSelectorQuery"];
                /** @description Only incidents of this kind. */
                kind?: components["schemas"]["IncidentKind"];
                /** @description Maximum items per page. */
                limit?: components["parameters"]["Limit"];
                /** @description Opaque cursor from a previous response nextCursor. */
                cursor?: components["parameters"]["Cursor"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description A page of incidents. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "id": "inc-0001",
                     *           "kind": "ingest_lag",
                     *           "severity": "warning",
                     *           "status": "open",
                     *           "title": "Ethereum Mainnet ingest is lagging",
                     *           "summary": "Indexing is more than 100 blocks behind the chain head.",
                     *           "provenance": "observed",
                     *           "dataSource": "live",
                     *           "chainSelector": "5009297550715157269",
                     *           "openedAt": "2026-01-15T12:00:00Z",
                     *           "updatedAt": "2026-01-15T12:00:30Z",
                     *           "evidence": [
                     *             {
                     *               "label": "Last block seen",
                     *               "value": "21000000",
                     *               "href": "/api/v1/chains/5009297550715157269"
                     *             },
                     *             {
                     *               "label": "Seconds since last block",
                     *               "value": "412"
                     *             }
                     *           ]
                     *         }
                     *       ],
                     *       "nextCursor": null
                     *     }
                     */
                    "application/json": components["schemas"]["IncidentPage"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    getIncident: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Incident id. */
                incidentId: components["parameters"]["IncidentId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The incident. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "id": "inc-0001",
                     *       "kind": "ingest_lag",
                     *       "severity": "warning",
                     *       "status": "open",
                     *       "title": "Ethereum Mainnet ingest is lagging",
                     *       "summary": "Indexing is more than 100 blocks behind the chain head.",
                     *       "provenance": "observed",
                     *       "dataSource": "live",
                     *       "chainSelector": "5009297550715157269",
                     *       "openedAt": "2026-01-15T12:00:00Z",
                     *       "updatedAt": "2026-01-15T12:00:30Z",
                     *       "evidence": [
                     *         {
                     *           "label": "Last block seen",
                     *           "value": "21000000",
                     *           "href": "/api/v1/chains/5009297550715157269"
                     *         },
                     *         {
                     *           "label": "Seconds since last block",
                     *           "value": "412"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["Incident"];
                };
            };
            404: components["responses"]["NotFound"];
            default: components["responses"]["Error"];
        };
    };
    getLiveness: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The process is alive. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "status": "ok"
                     *     }
                     */
                    "application/json": components["schemas"]["Liveness"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    getReadiness: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The service is ready. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "status": "ready",
                     *       "checks": [
                     *         {
                     *           "name": "database",
                     *           "ok": true
                     *         },
                     *         {
                     *           "name": "chains",
                     *           "ok": true,
                     *           "detail": "3 of 3 chains syncing"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["Readiness"];
                };
            };
            /** @description The service is not ready. */
            503: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "status": "not_ready",
                     *       "checks": [
                     *         {
                     *           "name": "database",
                     *           "ok": false,
                     *           "detail": "connection refused"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["Readiness"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    getMetrics: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Metrics in the Prometheus text exposition format. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example # HELP ccip_sentinel_up Whether the service is up.
                     *     # TYPE ccip_sentinel_up gauge
                     *     ccip_sentinel_up 1
                     */
                    "text/plain": string;
                };
            };
            default: components["responses"]["Error"];
        };
    };
    listLanes: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description All lanes. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "id": "5009297550715157269-4949039107694359620",
                     *           "source": {
                     *             "selector": "5009297550715157269",
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum Mainnet",
                     *             "chainId": 1,
                     *             "dataSource": "live",
                     *             "indexed": true
                     *           },
                     *           "dest": {
                     *             "selector": "4949039107694359620",
                     *             "name": "arbitrum-mainnet",
                     *             "displayName": "Arbitrum One",
                     *             "chainId": 42161,
                     *             "dataSource": "live",
                     *             "indexed": true
                     *           },
                     *           "dataSource": "live",
                     *           "enabled": true,
                     *           "onRamp": {
                     *             "address": "0x6666666666666666666666666666666666666666",
                     *             "typeAndVersion": "OnRamp 1.6.0"
                     *           },
                     *           "offRamp": {
                     *             "address": "0x7777777777777777777777777777777777777777",
                     *             "typeAndVersion": "OffRamp 1.6.0"
                     *           },
                     *           "stats": {
                     *             "windowSeconds": 86400,
                     *             "messages": 420,
                     *             "pending": 5,
                     *             "failed": 1,
                     *             "p50Seconds": 1200,
                     *             "p95Seconds": 2400
                     *           }
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["LaneList"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    listMessages: {
        parameters: {
            query?: {
                /** @description Only messages from this source chain. */
                sourceSelector?: components["schemas"]["ChainSelector"];
                /** @description Only messages to this destination chain. */
                destSelector?: components["schemas"]["ChainSelector"];
                /** @description Only messages in these states (repeatable). */
                state?: components["schemas"]["MessageState"][];
                /** @description Only messages with these flags (repeatable). */
                flag?: components["schemas"]["MessageFlag"][];
                /** @description Only messages from this sender. */
                sender?: components["schemas"]["HexBytes"];
                /** @description Only messages to this receiver. */
                receiver?: components["schemas"]["HexBytes"];
                /** @description Only messages sent in this source transaction. */
                txHash?: components["schemas"]["Hash32"];
                /** @description Only messages sent at or after this time. */
                sentAfter?: components["schemas"]["Timestamp"];
                /** @description Only messages sent before this time. */
                sentBefore?: components["schemas"]["Timestamp"];
                /** @description Free text: message id, transaction hash or address. */
                q?: string;
                /** @description Sort order. */
                sort?: "sentAt_desc" | "sentAt_asc" | "updatedAt_desc";
                /** @description Maximum items per page. */
                limit?: components["parameters"]["Limit"];
                /** @description Opaque cursor from a previous response nextCursor. */
                cursor?: components["parameters"]["Cursor"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description A page of messages. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "messageId": "0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
                     *           "source": {
                     *             "selector": "5009297550715157269",
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum Mainnet",
                     *             "chainId": 1,
                     *             "dataSource": "live",
                     *             "indexed": true
                     *           },
                     *           "dest": {
                     *             "selector": "4949039107694359620",
                     *             "name": "arbitrum-mainnet",
                     *             "displayName": "Arbitrum One",
                     *             "chainId": 42161,
                     *             "dataSource": "live",
                     *             "indexed": true
                     *           },
                     *           "laneId": "5009297550715157269-4949039107694359620",
                     *           "dataSource": "live",
                     *           "sequenceNumber": 1234,
                     *           "state": "committed",
                     *           "stateProvenance": "observed",
                     *           "flags": [
                     *             "delayed"
                     *           ],
                     *           "sender": "0x1111111111111111111111111111111111111111",
                     *           "receiver": "0x2222222222222222222222222222222222222222",
                     *           "sentAt": "2026-01-15T12:00:00Z",
                     *           "sourceTxHash": "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                     *           "tokenTransferCount": 1,
                     *           "ageSeconds": 900,
                     *           "updatedAt": "2026-01-15T12:00:30Z"
                     *         }
                     *       ],
                     *       "nextCursor": "eyJvIjoxfQ"
                     *     }
                     */
                    "application/json": components["schemas"]["MessagePage"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    getMessage: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Message id. */
                messageId: components["parameters"]["MessageId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The message. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "messageId": "0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
                     *       "source": {
                     *         "selector": "5009297550715157269",
                     *         "name": "ethereum-mainnet",
                     *         "displayName": "Ethereum Mainnet",
                     *         "chainId": 1,
                     *         "dataSource": "live",
                     *         "indexed": true
                     *       },
                     *       "dest": {
                     *         "selector": "4949039107694359620",
                     *         "name": "arbitrum-mainnet",
                     *         "displayName": "Arbitrum One",
                     *         "chainId": 42161,
                     *         "dataSource": "live",
                     *         "indexed": true
                     *       },
                     *       "laneId": "5009297550715157269-4949039107694359620",
                     *       "dataSource": "live",
                     *       "sequenceNumber": 1234,
                     *       "state": "committed",
                     *       "stateProvenance": "observed",
                     *       "flags": [
                     *         "delayed"
                     *       ],
                     *       "sender": "0x1111111111111111111111111111111111111111",
                     *       "receiver": "0x2222222222222222222222222222222222222222",
                     *       "sentAt": "2026-01-15T12:00:00Z",
                     *       "sourceTxHash": "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                     *       "tokenTransferCount": 1,
                     *       "ageSeconds": 900,
                     *       "updatedAt": "2026-01-15T12:00:30Z",
                     *       "feeToken": "0x3333333333333333333333333333333333333333",
                     *       "feeAmount": "1250000000000000",
                     *       "dataLength": 64,
                     *       "tokenTransfers": [
                     *         {
                     *           "token": "0x4444444444444444444444444444444444444444",
                     *           "amount": "1000000"
                     *         }
                     *       ],
                     *       "timeline": [
                     *         {
                     *           "stage": "sent",
                     *           "status": "done",
                     *           "provenance": "observed",
                     *           "at": "2026-01-15T12:00:00Z",
                     *           "chainSelector": "5009297550715157269",
                     *           "txHash": "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                     *           "blockNumber": 21000000,
                     *           "logIndex": 7,
                     *           "detail": "Message sent on the source chain."
                     *         },
                     *         {
                     *           "stage": "source_finalized",
                     *           "status": "done",
                     *           "provenance": "inferred",
                     *           "at": "2026-01-15T12:00:30Z",
                     *           "chainSelector": "5009297550715157269",
                     *           "detail": "Source block is at or below the finalized block.",
                     *           "rule": {
                     *             "id": "source-finality-v1",
                     *             "description": "A message is source-finalized once its block is at or below the finalized block.",
                     *             "inputs": [
                     *               {
                     *                 "label": "Last block seen",
                     *                 "value": "21000000",
                     *                 "href": "/api/v1/chains/5009297550715157269"
                     *               },
                     *               {
                     *                 "label": "Seconds since last block",
                     *                 "value": "412"
                     *               }
                     *             ]
                     *           }
                     *         },
                     *         {
                     *           "stage": "committed",
                     *           "status": "done",
                     *           "provenance": "observed",
                     *           "at": "2026-01-15T12:00:30Z",
                     *           "chainSelector": "4949039107694359620",
                     *           "txHash": "0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
                     *           "blockNumber": 300000000,
                     *           "logIndex": 2,
                     *           "detail": "Commit report accepted on the destination chain."
                     *         },
                     *         {
                     *           "stage": "executed",
                     *           "status": "expected",
                     *           "provenance": "inferred",
                     *           "detail": "Execution is expected soon after commit."
                     *         }
                     *       ],
                     *       "events": [
                     *         {
                     *           "chainSelector": "5009297550715157269",
                     *           "blockNumber": 21000000,
                     *           "blockHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                     *           "txHash": "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                     *           "logIndex": 7,
                     *           "contract": "0x5555555555555555555555555555555555555555",
                     *           "eventName": "CCIPSendRequested",
                     *           "canonical": true
                     *         }
                     *       ],
                     *       "expectations": {
                     *         "sourceFinalityBy": "2026-01-15T12:00:30Z",
                     *         "commitBy": "2026-01-15T12:30:00Z",
                     *         "executionBy": "2026-01-15T13:00:00Z",
                     *         "ruleIds": [
                     *           "source-finality-v1"
                     *         ]
                     *       }
                     *     }
                     */
                    "application/json": components["schemas"]["MessageDetail"];
                };
            };
            404: components["responses"]["NotFound"];
            default: components["responses"]["Error"];
        };
    };
    getStatsOverview: {
        parameters: {
            query?: {
                /** @description Window in seconds. */
                windowSeconds?: number;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Overview. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "windowSeconds": 86400,
                     *       "dataMode": "live",
                     *       "messagesTotal": 420,
                     *       "byState": [
                     *         {
                     *           "state": "executed",
                     *           "count": 400
                     *         },
                     *         {
                     *           "state": "committed",
                     *           "count": 15
                     *         },
                     *         {
                     *           "state": "failed",
                     *           "count": 5
                     *         }
                     *       ],
                     *       "pending": 15,
                     *       "failed": 5,
                     *       "stalled": 2,
                     *       "openIncidents": 3,
                     *       "chainsLive": 3,
                     *       "chainsTotal": 3
                     *     }
                     */
                    "application/json": components["schemas"]["Overview"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    getStatsLatency: {
        parameters: {
            query?: {
                /** @description Only messages from this source chain. */
                sourceSelector?: components["schemas"]["ChainSelector"];
                /** @description Only messages to this destination chain. */
                destSelector?: components["schemas"]["ChainSelector"];
                /** @description Stage to measure. */
                stage?: components["schemas"]["LatencyStage"];
                /** @description Window in seconds. */
                windowSeconds?: number;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Latency statistics. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "windowSeconds": 86400,
                     *       "stage": "end_to_end",
                     *       "sourceSelector": "5009297550715157269",
                     *       "destSelector": "4949039107694359620",
                     *       "count": 400,
                     *       "percentiles": {
                     *         "p50": 1200,
                     *         "p90": 1900,
                     *         "p95": 2400,
                     *         "p99": 3600
                     *       },
                     *       "histogram": [
                     *         {
                     *           "leSeconds": 600,
                     *           "count": 20
                     *         },
                     *         {
                     *           "leSeconds": 1800,
                     *           "count": 350
                     *         },
                     *         {
                     *           "leSeconds": 3600,
                     *           "count": 400
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["LatencyStats"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    listAlertRules: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description All alert rules. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "id": "rule-message-delayed",
                     *           "kind": "message_delayed",
                     *           "description": "Alert when a message takes longer than the threshold to execute.",
                     *           "severity": "warning",
                     *           "enabled": true,
                     *           "thresholdSeconds": 3600,
                     *           "channels": [
                     *             "ops-slack"
                     *           ]
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["AlertRuleList"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    streamEvents: {
        parameters: {
            query?: {
                /** @description Comma-separated topics to receive; defaults to all. */
                topics?: ("chains" | "providers" | "sync" | "reorgs" | "incidents" | "messages")[];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description An open text/event-stream response. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example event: chain.updated
                     *     data: {"chainSelector":"5009297550715157269","at":"2026-01-15T12:00:00Z"}
                     */
                    "text/event-stream": string;
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
}
