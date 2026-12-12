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
        /**
         * Service build and runtime information
         * @description Includes dataMode: whether the database holds live data, simulated data or both (ARCHITECTURE.md 31).
         */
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
        /**
         * List chains
         * @description Every configured chain. The configuration bounds the list, so it is returned whole (ARCHITECTURE.md 28.1).
         */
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
        /**
         * List RPC provider health
         * @description The configuration bounds the list, so it is returned whole (ARCHITECTURE.md 28.1).
         */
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
        /**
         * List sync streams
         * @description The configuration bounds the list, so it is returned whole (ARCHITECTURE.md 28.1).
         */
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
        /** List reorganisations */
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
    "/api/v1/messages": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List message summaries
         * @description Lists message summaries (ARCHITECTURE.md 28.2), ordered by sort. flags and the short assessment are computed when the request is served by core.AssessMessage with the lane's thresholds and the destination view of the lane (ARCHITECTURE.md 25.1). A filter on delayed, stalled or manual_execution_eligible reads candidates until the page is full or api.FlagScanLimit rows have been examined; the cursor then names the last candidate examined, so such a page can be short or empty and still have a nextCursor.
         */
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
        /**
         * Get one message
         * @description The summary of the message and what ARCHITECTURE.md 28.3 lists: what the send carried, the timeline, every event row, the lateness assessment with its inputs, the latencies and the anomalies.
         */
        get: operations["getMessage"];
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
        /**
         * List lanes
         * @description Lanes with their ramps, the status of each side as last read, and figures for a window (ARCHITECTURE.md 21.4, 28.4). Paged although the configuration bounds the list, because the bound is large and each lane costs several queries; sorted by source selector, then destination selector (ARCHITECTURE.md 28.1).
         */
        get: operations["listLanes"];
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
        /**
         * Totals for a landing page
         * @description Messages by state, messages not yet executed, delayed and stalled (marked as a lower bound when api.FlagScanLimit was reached for some lane, or when some lane could not be judged at all), open incidents by severity, chains by status (ARCHITECTURE.md 28.4).
         */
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
        /**
         * Latency distribution
         * @description The distribution of one latency for one lane or for all lanes over a window of at most 30 days (ARCHITECTURE.md 28.4). Give both sourceSelector and destSelector for a lane, or neither for all lanes; one alone is 400.
         */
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
        /**
         * List alert rules and channels
         * @description The rules of ARCHITECTURE.md 25.3 as configured, with thresholds, and the names and types of the delivery channels.
         */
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
         * Server-Sent Events stream of change hints
         * @description A Server-Sent Events stream of hints (ARCHITECTURE.md 28.6). A hint says that something changed and which object, never the new value: the client fetches the object through the operations above, so losing an event costs freshness, not correctness. Each event has an SSE event name and a JSON data line; x-sse-events gives the schema of the data of each name. resync is the first event of every stream, and is sent again when the server's listening connection was re-established and when the client's buffer of 256 events overflowed, in which case the buffer is dropped. There is no replay and Last-Event-ID is ignored. A comment line is sent every 15 seconds as a heartbeat. Hints for the same object within api.StreamCoalesce are sent once. At most api.StreamMaxClients streams are open per process; beyond that the answer is 503 with Retry-After.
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
    "/healthz": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Liveness probe
         * @description For probes (ARCHITECTURE.md 28.1). The conventions of /api/v1 do not apply: it takes no parameters and ignores any it is given. Every response carries Cache-Control: no-store.
         */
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
        /**
         * Readiness probe
         * @description For probes (ARCHITECTURE.md 28.1, 28.5). The conventions of /api/v1 do not apply: it takes no parameters and ignores any it is given, and a readiness that fails is 503 with the same JSON object, which says what is not ready. 200 when the database answers and its schema is the version the binary expects. Every response carries Cache-Control: no-store.
         */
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
        /**
         * Prometheus metrics
         * @description Served by every process on its HTTP listener (ARCHITECTURE.md 4, 16, 30). For scrapers: the conventions of /api/v1 do not apply, and it ignores any parameter (ARCHITECTURE.md 28.1).
         */
        get: operations["getMetrics"];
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
         * Format: date-time
         * @description RFC 3339 time in UTC, always with a trailing Z (ARCHITECTURE.md 28.1).
         * @example 2026-12-11T10:45:20Z
         */
        Timestamp: string;
        /**
         * @description CCIP chain selector as a decimal string without a leading zero, in the range 1 to 18446744073709551615 (an unsigned 64-bit integer other than zero). It is a string because it exceeds the range of a JSON number that clients can hold exactly (ARCHITECTURE.md 28.1). The pattern bounds only the number of digits (1 to 20); a value of 20 digits above 18446744073709551615 matches it but is outside the range, and in a request it is answered with 400 like any malformed value.
         * @example 5009297550715157269
         */
        ChainSelector: string;
        /**
         * @description The id of an incident, a reorganisation or a reconciliation run: the stored id as a decimal string without a leading zero, in the range 1 to 9223372036854775807 (a positive signed 64-bit integer) (ARCHITECTURE.md 28.1). The pattern bounds only the number of digits (1 to 19); a value of 19 digits above 9223372036854775807 matches it but is outside the range, and in a request it is answered with 400 like any malformed value.
         * @example 17
         */
        DecimalId: string;
        /**
         * @description Non-negative integer, such as a token amount in the token's smallest unit, as a decimal string (ARCHITECTURE.md 28.1).
         * @example 2500000000
         */
        DecimalString: string;
        /**
         * @description 32-byte hash as lowercase 0x-prefixed hex.
         * @example 0xe4c122db8fb31270512cd4d2e89830b15461ec308a9e0359f6c49556c959cfaf
         */
        Hash32: string;
        /**
         * @description 20-byte EVM address as lowercase 0x-prefixed hex.
         * @example 0x53d4fdf8a4864de4b73e9e5e9a0a20db132ac1c8
         */
        EvmAddress: string;
        /**
         * @description Bytes as lowercase 0x-prefixed hex. An address of another chain family is hex of whatever length that family uses (ARCHITECTURE.md 28.1).
         * @example 0x
         */
        HexBytes: string;
        /**
         * @description A lane: the source and the destination selector in decimal, as <source>-<destination> (ARCHITECTURE.md 21.4). Each half is a ChainSelector: no leading zero, in the range 1 to 18446744073709551615. The pattern bounds only the number of digits of each half (1 to 20); a half of 20 digits above 18446744073709551615 matches it but is outside the range, and in a request it is answered with 400 like any malformed value.
         * @example 5009297550715157269-4949039107694359620
         */
        LaneId: string;
        /** @description An error, as problem details for HTTP APIs (RFC 9457). Every error of this API has this form (ARCHITECTURE.md 28.1). */
        Problem: {
            /**
             * Format: uri-reference
             * @description URI reference identifying the problem type; about:blank when there is no more specific type.
             */
            type: string;
            /** @description Short summary of the problem type. */
            title: string;
            /** @description HTTP status code. */
            status: number;
            /** @description Explanation specific to this occurrence. */
            detail?: string;
            /**
             * Format: uri-reference
             * @description URI reference identifying this occurrence.
             */
            instance?: string;
            /** @description The request id; equal to the X-Request-Id response header. */
            requestId: string;
        };
        /**
         * @description Where chain data comes from (core.DataSource, ARCHITECTURE.md 31). live: a public blockchain network. simulated: a local development chain or synthetic data. A message or lane with one simulated side is simulated.
         * @enum {string}
         */
        DataSource: "live" | "simulated";
        /**
         * @description Which kinds of chains are configured (ARCHITECTURE.md 31): only live, only simulated, or both (mixed). Derived from the configured chains, so it never says that there is no data.
         * @enum {string}
         */
        DataMode: "live" | "simulated" | "mixed";
        /**
         * @description How the service knows a fact (core.Provenance, ARCHITECTURE.md 1). observed: backed by on-chain evidence the service read itself. inferred: derived from observed facts by a documented rule, which is named beside the value with its inputs.
         * @enum {string}
         */
        Provenance: "observed" | "inferred";
        /**
         * @description A documented rule that produces inferred facts (core.RuleSourceReady, core.RuleExecutionDelay, core.RuleLaneStatus). source-ready/v1: ARCHITECTURE.md 22.3. execution-delay/v1: ARCHITECTURE.md 25.1. lane-status/v1: ARCHITECTURE.md 21.3.
         * @enum {string}
         */
        RuleId: "source-ready/v1" | "execution-delay/v1" | "lane-status/v1";
        /**
         * @description Severity of an incident (core.Severity).
         * @enum {string}
         */
        Severity: "info" | "warning" | "critical";
        /** @description A labelled fact supporting an incident (core.Evidence). */
        Evidence: {
            /** @description What the value is. */
            label: string;
            /** @description The value, as text. */
            value: string;
            /**
             * Format: uri-reference
             * @description Link to the related API object.
             */
            href?: string;
        };
        /** @description Build and runtime information about the service (ARCHITECTURE.md 28.5). */
        Meta: {
            /** @description Service name. */
            name: string;
            /** @description Version of the binary. */
            version: string;
            /**
             * Format: int64
             * @description Version of the database schema the binary expects.
             */
            schemaVersion: number;
            /** @description Source commit the binary was built from. */
            commit: string;
            /** @description When the binary was built. */
            builtAt: components["schemas"]["Timestamp"];
            /** @description When this process started. */
            startedAt: components["schemas"]["Timestamp"];
            dataMode: components["schemas"]["DataMode"];
            /** @description Statement that the project is independent and not affiliated with Chainlink Labs. */
            notice: string;
            /**
             * @description Major version of this API.
             * @enum {string}
             */
            apiVersion: "v1";
        };
        /**
         * @description Ingestion status of a chain (core.ChainStatus). syncing: catching up to the head. live: following the head. degraded: ingestion is impaired, for example no provider is healthy or the head has stopped advancing. halted: the chain's live stream is halted; the stream's haltKind says why and whether it resumes by itself (ARCHITECTURE.md 7.7). unknown: nothing has been recorded yet, or the chain's first contract discovery has not succeeded.
         * @enum {string}
         */
        ChainStatus: "syncing" | "live" | "degraded" | "halted" | "unknown";
        /** @description A block as recorded by the service. */
        BlockPointer: {
            /**
             * Format: int64
             * @description Block number.
             */
            number: number;
            hash: components["schemas"]["Hash32"];
            /** @description Block time. */
            timestamp: components["schemas"]["Timestamp"];
            /** @description When the service recorded the block, on its own clock. */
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
        /** @description How a chain's final block is determined (core.FinalityPolicy, ARCHITECTURE.md 6.1 and 24). The mode, its parameter and safeTag are what is stored with the chain; source and expectedFinalitySeconds come from the configuration of the process that answers and are absent when that configuration does not name the chain (ARCHITECTURE.md 28.5). */
        FinalityPolicy: {
            /**
             * @description tag: trust the node's finalized tag. depth: the head minus a fixed number of blocks (core.FinalityMode).
             * @enum {string}
             */
            mode: "tag" | "depth";
            /**
             * Format: int64
             * @description Blocks below the head; present when mode is depth.
             */
            depth?: number;
            /**
             * Format: int64
             * @description Blocks subtracted from the finalized tag; present when mode is tag and the offset is not zero.
             */
            tagOffset?: number;
            /** @description Whether the chain serves a meaningful safe tag. */
            safeTag: boolean;
            /**
             * @description Where the policy comes from (ARCHITECTURE.md 28.3): preset, the built-in policy of a chain of section 24, which gives its evidence; configured, a policy an operator set. Absent for a chain the configuration does not name.
             * @enum {string}
             */
            source?: "preset" | "configured";
            /**
             * Format: int64
             * @description The chain's expectedFinality, in seconds, from the configuration of the deployment (ARCHITECTURE.md 24, 28.5). It sets the default of finalityStallAfter; no judgement about a message rests on it. Absent for a chain the configuration does not name.
             */
            expectedFinalitySeconds?: number;
        };
        /** @description The position of the chain's live stream (ARCHITECTURE.md 28.5). There is no lag in seconds: the block time of a cursor's position is not stored. */
        IngestProgress: {
            /**
             * Format: int64
             * @description The next block the live stream reads.
             */
            nextBlock: number;
            /**
             * Format: int64
             * @description Blocks between the recorded head and the last block read.
             */
            lagBlocks: number;
        };
        /** @description A configured chain and its recorded position (tables chains and chain_state). */
        Chain: {
            /**
             * Format: int64
             * @description EVM chain id.
             */
            chainId: number;
            selector: components["schemas"]["ChainSelector"];
            /** @description Configured name. */
            name: string;
            /** @description Human-readable name. */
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
            /** @description Whether the chain is indexed. */
            enabled: boolean;
            finality: components["schemas"]["FinalityPolicy"];
            status: components["schemas"]["ChainStatus"];
            /** @description Why the status is not live. */
            statusReason?: string;
            /** @description The recorded head. */
            head?: components["schemas"]["BlockPointer"];
            /** @description The recorded safe block, when the chain serves one. */
            safe?: components["schemas"]["BlockRef"];
            /** @description The recorded finalized block under the chain's finality policy. */
            finalized?: components["schemas"]["BlockPointer"];
            /**
             * Format: int64
             * @description Highest block that was read again after it became final and matched what is stored. Absent until the first reconciliation pass.
             */
            verifiedThrough?: number;
            /** @description The position of the live stream; null while the chain has no live stream, which is the case until its first ramp is confirmed (ARCHITECTURE.md 21.2, 28.5). */
            ingest: components["schemas"]["IngestProgress"] | (never | null);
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
            /** @description When the last reorganisation of the chain was detected. */
            lastReorgAt?: components["schemas"]["Timestamp"];
            /** @description When the recorded position last changed. */
            updatedAt: components["schemas"]["Timestamp"];
        };
        /** @description Every configured chain. The configuration bounds the list, so it is returned whole, not paged (ARCHITECTURE.md 28.1). */
        ChainList: {
            /** @description The chains. */
            items: components["schemas"]["Chain"][];
        };
        /** @description The most recent error of a provider. */
        ProviderError: {
            /**
             * @description Error classification (core.ErrorKind).
             * @enum {string}
             */
            kind: "unknown" | "transient" | "rate_limited" | "range_too_large" | "response_too_large" | "not_found" | "unsupported" | "inconsistent" | "invalid_request" | "fatal" | "canceled";
            /** @description Sanitised message; never contains a URL, key or credential. */
            message: string;
            /** @description When the error happened. */
            at: components["schemas"]["Timestamp"];
        };
        /** @description Request latency percentiles in milliseconds. */
        LatencyMs: {
            /** @description Median, in milliseconds. */
            p50: number;
            /** @description 95th percentile, in milliseconds. */
            p95: number;
        };
        /** @description Health of one RPC provider of one chain (table provider_status, core.ProviderStatus). */
        Provider: {
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description EVM chain id.
             */
            chainId: number;
            dataSource: components["schemas"]["DataSource"];
            /** @description Provider name from the configuration. */
            name: string;
            /** @description Scheme and host only; never a path, query or credential. */
            host: string;
            /**
             * @description Overall state (core.ProviderState).
             * @enum {string}
             */
            state: "healthy" | "degraded" | "rate_limited" | "circuit_open" | "unknown";
            /**
             * @description Circuit breaker state (core.CircuitState).
             * @enum {string}
             */
            circuit: "closed" | "half_open" | "open";
            latencyMs: components["schemas"]["LatencyMs"];
            /** @description Fraction of successful requests in the window. */
            successRate: number;
            /** @description Request rate over the window. */
            requestsPerMinute: number;
            /**
             * Format: int64
             * @description Rate-limit answers in the window.
             */
            rateLimitedCount: number;
            /**
             * Format: int64
             * @description Failures since the last success.
             */
            consecutiveFailures: number;
            /**
             * Format: int64
             * @description Latest block number the provider reported.
             */
            headNumber?: number;
            /**
             * Format: int64
             * @description Blocks behind the best head seen across the chain's providers.
             */
            headLagBlocks?: number;
            /** @description Whether the provider serves the finalized tag. */
            supportsFinalizedTag: boolean;
            /** @description Time of the last successful request. */
            lastSuccessAt?: components["schemas"]["Timestamp"];
            lastError?: components["schemas"]["ProviderError"];
            /** @description Window the rates cover, in seconds. */
            windowSeconds: number;
            /** @description When the snapshot was written. */
            updatedAt: components["schemas"]["Timestamp"];
        };
        /** @description Providers, optionally of one chain. The configuration bounds the list, so it is returned whole, not paged (ARCHITECTURE.md 28.1). */
        ProviderList: {
            /** @description The providers. */
            items: components["schemas"]["Provider"][];
        };
        /** @description One ingestion stream of a chain: its live stream or a bounded backfill, a row of table ingest_cursors (ARCHITECTURE.md 28.5). */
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
             * @description Last block of the range; null for the live stream.
             */
            toBlock: number | null;
            /**
             * Format: int64
             * @description The next block the stream reads.
             */
            nextBlock: number;
            /**
             * @description Stream status.
             * @enum {string}
             */
            status: "active" | "complete" | "halted";
            /**
             * @description Why a halted stream halted, which decides how it resumes (ARCHITECTURE.md 7.7); null unless status is halted. range_failed: a range kept failing; the engine retries it on its own and the stream becomes active again at the first success. finality_violation: a block recorded as final was replaced; the stream stays halted until it is resumed by hand.
             * @enum {string|null}
             */
            haltKind: "range_failed" | "finality_violation" | null;
            /** @description Why the stream halted; null unless status is halted. */
            statusReason: string | null;
            /** @description Progress from 0 to 100; null for the live stream. */
            percent: number | null;
            /** @description Backfill streams that have made progress: the mean rate over the stream's whole life, (nextBlock - fromBlock) / (updatedAt - createdAt) in seconds, pauses included. Null otherwise, and always for the live stream (ARCHITECTURE.md 28.5). */
            blocksPerSecond: number | null;
            /** @description Active backfill streams with a blocksPerSecond: the blocks that remain (toBlock - nextBlock + 1) divided by blocksPerSecond. Null otherwise, and always for the live stream (ARCHITECTURE.md 28.5). */
            etaSeconds: number | null;
            /** @description When the stream was created. */
            createdAt: components["schemas"]["Timestamp"];
            /** @description When the stream last moved. */
            updatedAt: components["schemas"]["Timestamp"];
        };
        /** @description Sync streams, optionally of one chain. The configuration bounds the list, so it is returned whole, not paged (ARCHITECTURE.md 28.1). */
        SyncStreamList: {
            /** @description The streams. */
            items: components["schemas"]["SyncStream"][];
        };
        /** @description A detected reorganisation: a block the service had stored is no longer on the canonical chain (table reorgs, core.Reorg). */
        Reorg: {
            /** @description Reorganisation id. */
            id: components["schemas"]["DecimalId"];
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description EVM chain id.
             */
            chainId: number;
            dataSource: components["schemas"]["DataSource"];
            /** @description When the reorganisation was detected. */
            detectedAt: components["schemas"]["Timestamp"];
            /**
             * Format: int64
             * @description Upper bound on the number of replaced blocks: the height of the old tip minus that of the surviving ancestor. The window of stored blocks is sparse, so the exact fork point is not known.
             */
            depth: number;
            /** @description Newest stored block that is still canonical. Absent only when beyondFinality is true and no stored block survived. */
            ancestor?: components["schemas"]["BlockRef"];
            /** @description Newest stored block before the reorganisation. */
            oldTip: components["schemas"]["BlockRef"];
            /** @description Head of the chain when the reorganisation was detected. */
            newHead: components["schemas"]["BlockRef"];
            /**
             * Format: int64
             * @description Stored blocks marked as no longer canonical.
             */
            blocksOrphaned: number;
            /**
             * Format: int64
             * @description Stored logs marked as no longer canonical.
             */
            logsOrphaned: number;
            /** @description Whether a block recorded as final was replaced. Ingestion of the chain halts when this happens. */
            beyondFinality: boolean;
        };
        /** @description A page of reorganisations, newest first. */
        ReorgPage: {
            /** @description The reorganisations. */
            items: components["schemas"]["Reorg"][];
            /** @description Cursor of the next page; null when, and only when, the list has ended. Compare it with null: it is never empty. */
            nextCursor: string | null;
        };
        /** @description A pass that read a final block range again and compared it with what is stored (table reconciliation_runs). */
        ReconciliationRun: {
            /** @description Run id. */
            id: components["schemas"]["DecimalId"];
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
            /** @description When the range was checked. */
            checkedAt: components["schemas"]["Timestamp"];
            /**
             * Format: int64
             * @description Logs stored for the range.
             */
            logsStored: number;
            /**
             * Format: int64
             * @description Logs the chain returned for the range.
             */
            logsRefetched: number;
            /**
             * Format: int64
             * @description Logs on the chain but not stored.
             */
            missing: number;
            /**
             * Format: int64
             * @description Logs stored but not on the chain.
             */
            extra: number;
            /**
             * @description match: the stored logs equal the chain. repaired: a difference was confirmed by a second read and repaired. inconclusive: a difference was seen and not acted on, and nothing was changed: the reads did not agree, one provider alone could not justify removing a stored log, or a final block differs and the chain was halted.
             * @enum {string}
             */
            outcome: "match" | "repaired" | "inconclusive";
        };
        /** @description A page of reconciliation runs, newest first. */
        ReconciliationPage: {
            /** @description The runs. */
            items: components["schemas"]["ReconciliationRun"][];
            /** @description Cursor of the next page; null when, and only when, the list has ended. Compare it with null: it is never empty. */
            nextCursor: string | null;
        };
        /**
         * @description Kind of incident, exactly core.IncidentKind (ARCHITECTURE.md 25.2, 25.3, 28.5). The indexer opens all_providers_down, chain_halted, reorg_beyond_finality, reconciliation_mismatch, unsupported_contract and decode_failures; the alert evaluator opens the others.
         * @enum {string}
         */
        IncidentKind: "all_providers_down" | "chain_halted" | "reorg_beyond_finality" | "reconciliation_mismatch" | "unsupported_contract" | "decode_failures" | "messages_delayed" | "executions_failed" | "commit_unexecuted" | "finality_stalled" | "head_stalled" | "lane_cursed" | "lane_disabled";
        /**
         * @description Incident status (table incidents, ARCHITECTURE.md 28.5).
         * @enum {string}
         */
        IncidentStatus: "open" | "resolved";
        /**
         * @description How a resolved incident ended (core.IncidentResolution, ARCHITECTURE.md 25.2). cleared: the condition no longer holds. expired: its evidence aged out of the rule's lookback, and nothing is known to have been fixed.
         * @enum {string}
         */
        IncidentResolution: "cleared" | "expired";
        /** @description A detected problem, open or resolved (table incidents). */
        Incident: {
            /** @description Incident id. */
            id: components["schemas"]["DecimalId"];
            kind: components["schemas"]["IncidentKind"];
            severity: components["schemas"]["Severity"];
            status: components["schemas"]["IncidentStatus"];
            /** @description How the incident ended; null while it is open. */
            resolution: components["schemas"]["IncidentResolution"] | (null);
            /** @description Short title. */
            title: string;
            /** @description One or two sentences describing the problem. */
            summary: string;
            provenance: components["schemas"]["Provenance"];
            dataSource: components["schemas"]["DataSource"];
            chainSelector?: components["schemas"]["ChainSelector"];
            laneId?: components["schemas"]["LaneId"];
            messageId?: components["schemas"]["Hash32"];
            /** @description When the incident opened. */
            openedAt: components["schemas"]["Timestamp"];
            /** @description When the incident last changed. */
            updatedAt: components["schemas"]["Timestamp"];
            /** @description When the incident resolved; present only when resolved. */
            resolvedAt?: components["schemas"]["Timestamp"];
            /** @description Facts supporting the incident. A count that reached a scan limit says that it is a lower bound (ARCHITECTURE.md 25.3). */
            evidence: components["schemas"]["Evidence"][];
        };
        /** @description A page of incidents, newest first. */
        IncidentPage: {
            /** @description The incidents. */
            items: components["schemas"]["Incident"][];
            /** @description Cursor of the next page; null when, and only when, the list has ended. Compare it with null: it is never empty. */
            nextCursor: string | null;
        };
        /** @description Liveness probe result. */
        Liveness: {
            /**
             * @description Always ok while the process serves.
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
            /** @description Detail, when there is one. */
            detail?: string;
        };
        /** @description Readiness probe result. Ready means that the database answers and its schema is the version the binary expects (ARCHITECTURE.md 28.5). */
        Readiness: {
            /**
             * @description Overall readiness.
             * @enum {string}
             */
            status: "ready" | "not_ready";
            /** @description Individual checks. */
            checks: components["schemas"]["ReadinessCheck"][];
        };
        /**
         * @description CCIP contract family whose events describe the message (core.MessageVersion).
         * @enum {string}
         */
        MessageVersion: "1.6" | "2.0";
        /**
         * @description Lifecycle state (core.MessageState, ARCHITECTURE.md 23.1), computed from the evidence that is canonical now. sent: the source OnRamp accepted the message. source_finalized: the finality the message asked for has been reached on the source chain; the one inferred state (rule source-ready/v1). committed: a commit report covering the message was accepted (1.6 only). failed: the destination OffRamp recorded a failed execution and no successful one has been seen. That need not be the message's fault: in 1.6 it is a failed attempt to execute a committed message, and a manual attempt with wrong off-chain token data fails too; in 2.0 anyone can call execute, and a call with wrong verifier data is recorded as a failure as well. executed: execution succeeded. orphaned: every event of the message was seen only on blocks that are no longer canonical.
         * @enum {string}
         */
        MessageState: "sent" | "source_finalized" | "committed" | "failed" | "executed" | "orphaned";
        /**
         * @description A condition reported beside the state (core.MessageFlag, ARCHITECTURE.md 25.1, 28.2). reorged is observed: a stored mark that some event of the message was seen on a block that is no longer canonical. delayed, stalled and manual_execution_eligible are conclusions of rule execution-delay/v1, computed when the request is served; their inputs are in the message's own resource (MessageDetail.expectations). delayed and stalled: execution is overdue by the lane's first or second threshold. manual_execution_eligible: the destination contract's rules let anyone execute the message now.
         * @enum {string}
         */
        MessageFlag: "delayed" | "stalled" | "manual_execution_eligible" | "reorged";
        /**
         * @description Whether a message could be judged for lateness, and if not, why (core.AssessmentReason, ARCHITECTURE.md 25.1). The reason is the first that applies, in the order listed here, with assessed last. A message without a lateness flag is on time only when the reason is assessed; every other reason means that the service cannot tell.
         * @enum {string}
         */
        AssessmentReason: "executed" | "orphaned" | "send_not_observed" | "not_ready" | "destination_not_indexed" | "destination_not_live" | "destination_incomplete" | "before_coverage" | "destination_catching_up" | "assessed";
        /**
         * @description The source-side condition a message asks CCIP to wait for (core.RequestedFinalityMode, ARCHITECTURE.md 20.3). Every 1.6 message asks for finalized.
         * @enum {string}
         */
        RequestedFinalityMode: "finalized" | "safe" | "depth";
        /** @description The finality a message asked for (ARCHITECTURE.md 20.3). */
        RequestedFinality: {
            mode: components["schemas"]["RequestedFinalityMode"];
            /**
             * Format: int64
             * @description Blocks to wait for; set only when mode is depth.
             */
            depth: number | null;
            /** @description The four bytes of a 2.0 message as sent; null for 1.6. */
            raw: string | null;
        };
        /** @description A chain named by a message or lane. A chain the service does not index is known only by its selector. */
        ChainRef: {
            selector: components["schemas"]["ChainSelector"];
            /** @description Whether the chain is configured and indexed. */
            indexed: boolean;
            /**
             * Format: int64
             * @description EVM chain id; null when the chain is not indexed.
             */
            chainId: number | null;
            /** @description Configured name; null when the chain is not indexed. */
            name: string | null;
            /** @description Human-readable name; null when the chain is not indexed. */
            displayName: string | null;
            /** @description The chain's data source; null when the chain is not indexed. */
            dataSource: components["schemas"]["DataSource"] | (null);
        };
        /** @description Where an event was seen: the identity of its log (ARCHITECTURE.md 23.4). */
        EvidenceRef: {
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description Block number.
             */
            blockNumber: number;
            blockHash: components["schemas"]["Hash32"];
            /**
             * Format: int64
             * @description Index of the log in its block.
             */
            logIndex: number;
            txHash: components["schemas"]["Hash32"];
        };
        /** @description The send of a message as the summary stores it (ARCHITECTURE.md 22.2). Observed. */
        SendPointer: {
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description Block number.
             */
            blockNumber: number;
            blockHash: components["schemas"]["Hash32"];
            /**
             * Format: int64
             * @description Index of the log in its block.
             */
            logIndex: number;
            txHash: components["schemas"]["Hash32"];
            /** @description Block time. */
            at: components["schemas"]["Timestamp"];
            /** @description Whether the block is at or below the chain's recorded finalized block (ARCHITECTURE.md 22.3). */
            final: boolean;
        };
        /** @description The first canonical commit root covering a 1.6 message, as the summary stores it (ARCHITECTURE.md 22.2). Observed. */
        CommitPointer: {
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description Block number.
             */
            blockNumber: number;
            blockHash: components["schemas"]["Hash32"];
            /**
             * Format: int64
             * @description Index of the log in its block.
             */
            logIndex: number;
            /**
             * Format: int64
             * @description Index of the root in its report: the blessed roots first, then the unblessed.
             */
            rootIndex: number;
            txHash: components["schemas"]["Hash32"];
            /** @description Block time. */
            at: components["schemas"]["Timestamp"];
            /** @description Whether the block is at or below the chain's recorded finalized block. */
            final: boolean;
        };
        /** @description The deciding execution, as the summary stores it: the first success, or else the last failure (ARCHITECTURE.md 22.2). Observed. */
        ExecutionPointer: {
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description Block number.
             */
            blockNumber: number;
            blockHash: components["schemas"]["Hash32"];
            /**
             * Format: int64
             * @description Index of the log in its block.
             */
            logIndex: number;
            txHash: components["schemas"]["Hash32"];
            /** @description Block time. */
            at: components["schemas"]["Timestamp"];
            /** @description Whether the block is at or below the chain's recorded finalized block. */
            final: boolean;
            /** @description Whether the execution succeeded. */
            success: boolean;
            offRamp: components["schemas"]["EvmAddress"];
        };
        /** @description Whether the source-side condition the message asked for has been reached, with the rule and its inputs (rule source-ready/v1, ARCHITECTURE.md 22.3, 23.1, 28.3). Always inferred. The moment of readiness is recorded on two clocks; whether the service saw it happen is witnessed. */
        SourceReadiness: {
            /**
             * @description Always inferred.
             * @enum {string}
             */
            provenance: "inferred";
            /**
             * @description The rule.
             * @enum {string}
             */
            rule: "source-ready/v1";
            /** @description Whether the condition has been reached at a recorded position of the source chain. */
            ready: boolean;
            /** @description The condition that was met: the one the message asked for when it holds, finalized otherwise. Null while not ready. */
            readyBy: components["schemas"]["RequestedFinalityMode"] | (null);
            /**
             * Format: int64
             * @description The recorded block that met the condition: the finalized or safe block, or the head for a depth. Null while not ready.
             */
            readyBlockNumber: number | null;
            /** @description Block time of the source chain's recorded head when the service recorded the message ready: the chain's own clock. Null while not ready. When witnessed is false it is only an upper bound: the message may have been ready earlier. */
            readyHeadTime: components["schemas"]["Timestamp"] | (null);
            /** @description The service's clock when it recorded the message ready. Null while not ready. */
            readyObservedAt: components["schemas"]["Timestamp"] | (null);
            /** @description True when the service saw the message become ready: the moment lies between two consecutive recorded positions of the source chain at most lifecycle.MaxObservationGap apart. False when it was recorded from a batch alone, after a gap, or when the condition already held at the previous position; then readyHeadTime and readyObservedAt are upper bounds. False while not ready. */
            witnessed: boolean;
            /** @description The other inputs of the rule. */
            inputs: {
                sendChainSelector: components["schemas"]["ChainSelector"];
                /**
                 * Format: int64
                 * @description Block of the send.
                 */
                sendBlockNumber: number;
                requestedFinality: components["schemas"]["RequestedFinality"];
                /** @description The source chain's finality policy, with its source. */
                finalityPolicy: components["schemas"]["FinalityPolicy"];
            };
        };
        /** @description The short form of the lateness assessment, computed when the request is served (core.AssessMessage, rule execution-delay/v1, ARCHITECTURE.md 28.1, 28.2): the rule and its outcome. Its inputs are in the message's own resource, MessageDetail.expectations. */
        Assessment: {
            /**
             * @description Always inferred.
             * @enum {string}
             */
            provenance: "inferred";
            /**
             * @description The rule.
             * @enum {string}
             */
            rule: "execution-delay/v1";
            reason: components["schemas"]["AssessmentReason"];
        };
        /** @description A message as the summary row describes it (ARCHITECTURE.md 22.2), with the flags and assessment computed when the request is served (28.2). Block times (sentAt, committedAt, executedAt) are observed; sourceReady is inferred. */
        MessageSummary: {
            messageId: components["schemas"]["Hash32"];
            version: components["schemas"]["MessageVersion"];
            state: components["schemas"]["MessageState"];
            /** @description inferred for source_finalized, whose rule and inputs are in sourceReady; observed otherwise. */
            stateProvenance: components["schemas"]["Provenance"];
            dataSource: components["schemas"]["DataSource"];
            laneId: components["schemas"]["LaneId"];
            source: components["schemas"]["ChainRef"];
            dest: components["schemas"]["ChainRef"];
            /**
             * Format: int64
             * @description Sequence number (2.0: the message number). Null when the send was observed but its body could not be decoded.
             */
            sequenceNumber: number | null;
            /** @description The caller of the Router on the source chain; null when the send was not observed. */
            sender: components["schemas"]["EvmAddress"] | (null);
            /** @description The receiver in the destination chain's own encoding; null when the send was not observed or its body was not decoded. */
            receiver: components["schemas"]["HexBytes"] | (null);
            /** @description Block time of the send; null when the send was not observed. */
            sentAt: components["schemas"]["Timestamp"] | (null);
            /** @description The send; null when it was not observed. */
            send: components["schemas"]["SendPointer"] | (never | null);
            /** @description Source readiness with its rule, its two times, whether it was witnessed, and its inputs; null when the send was not observed. */
            sourceReady: components["schemas"]["SourceReadiness"] | (never | null);
            /** @description Block time of the commit (1.6); null when none was seen. */
            committedAt: components["schemas"]["Timestamp"] | (null);
            /** @description The commit root (1.6); null when none was seen. */
            commit: components["schemas"]["CommitPointer"] | (never | null);
            /** @description Block time of the successful execution; null when none was seen. */
            executedAt: components["schemas"]["Timestamp"] | (null);
            /** @description The deciding execution; null when no attempt was seen. */
            execution: components["schemas"]["ExecutionPointer"] | (never | null);
            /**
             * Format: int64
             * @description Canonical execution attempts.
             */
            attempts: number;
            /**
             * Format: int64
             * @description Canonical attempts that failed.
             */
            failedAttempts: number;
            /** @description Block time of the first attempt. */
            firstAttemptAt: components["schemas"]["Timestamp"] | (null);
            /** @description Block time of the last attempt. */
            lastAttemptAt: components["schemas"]["Timestamp"] | (null);
            /** @description Flags that apply now, in the order delayed, stalled, manual_execution_eligible, reorged (ARCHITECTURE.md 28.2). reorged is observed, the summary's own stored mark. The other three are the conclusions of rule execution-delay/v1, computed when the request is served; their inputs are in the message's own resource. They change as time passes without any event, and no stream hint announces it. */
            flags: components["schemas"]["MessageFlag"][];
            assessment: components["schemas"]["Assessment"];
            /** @description The block time of the send, or of the first attempt when the send was not observed. Lists are ordered by (orderingTime, messageId). */
            orderingTime: components["schemas"]["Timestamp"];
            /** @description When the summary last changed. */
            updatedAt: components["schemas"]["Timestamp"];
        };
        /** @description A page of message summaries. */
        MessagePage: {
            /** @description The messages. */
            items: components["schemas"]["MessageSummary"][];
            /** @description Cursor of the next page; null when, and only when, the list has ended. Compare it with null: it is never empty. */
            nextCursor: string | null;
        };
        /** @description A token transfer carried by a send, as emitted (ARCHITECTURE.md 20.2, 20.5). A field the version does not carry is null. */
        TokenTransfer: {
            sourcePool: components["schemas"]["HexBytes"];
            /** @description Token on the source chain; null for 1.6, whose send names only the pool. */
            sourceToken: components["schemas"]["HexBytes"] | (null);
            destToken: components["schemas"]["HexBytes"];
            /** @description Token receiver (2.0); null for 1.6. */
            receiver: components["schemas"]["HexBytes"] | (null);
            /** @description Amount delivered on the destination, after any pool fee. */
            amount: components["schemas"]["DecimalString"];
            /** @description Amount the sender asked to move, before pool fees (2.0); null for 1.6. */
            requestedAmount: components["schemas"]["DecimalString"] | (null);
        };
        /** @description What the send carried (ARCHITECTURE.md 20.2, 20.5, 28.3). */
        SendDetails: {
            onRamp: components["schemas"]["EvmAddress"];
            /** @description False for a 2.0 send whose packed message has a version the decoder does not know: the fields from the message body are then null. */
            bodyDecoded: boolean;
            feeToken: components["schemas"]["EvmAddress"];
            /** @description Fee the OnRamp charged, in the smallest unit of feeToken: a lower bound on what the sender paid. */
            feeAmount: components["schemas"]["DecimalString"];
            /** @description Token transfers. */
            tokenTransfers: components["schemas"]["TokenTransfer"][];
            /**
             * Format: int64
             * @description Length of the payload in bytes; null when the body was not decoded.
             */
            payloadLength: number | null;
            requestedFinality: components["schemas"]["RequestedFinality"];
        };
        /** @description A Merkle root of a 1.6 commit report covering the message (ARCHITECTURE.md 20.1, 22.5). */
        CommitRoot: {
            offRamp: components["schemas"]["EvmAddress"];
            sourceSelector: components["schemas"]["ChainSelector"];
            /** @description The source OnRamp as emitted: 32 bytes, left-padded, for an EVM source; the source family's own encoding otherwise. */
            onRamp: components["schemas"]["HexBytes"];
            /**
             * Format: int64
             * @description First sequence number covered.
             */
            minSeqNr: number;
            /**
             * Format: int64
             * @description Last sequence number covered.
             */
            maxSeqNr: number;
            merkleRoot: components["schemas"]["Hash32"];
            /** @description Whether the root was in the blessed list. */
            blessed: boolean;
            /**
             * Format: int64
             * @description Index of the root in its report.
             */
            rootIndex: number;
        };
        /** @description What the transaction that carried an execution says (ARCHITECTURE.md 27). Fetched after ingestion; every field is optional and null until known. */
        ExecutionDetails: {
            /**
             * @description pending: not fetched yet. done: fetched. unavailable: the transaction could not be fetched.
             * @enum {string}
             */
            status: "pending" | "done" | "unavailable";
            /** @description Sender of the transaction. */
            txFrom: components["schemas"]["EvmAddress"] | (null);
            /** @description Recipient of the transaction. */
            txTo: components["schemas"]["EvmAddress"] | (null);
            /** @description Function selector of the call. */
            functionSelector: string | null;
            /** @description 1.6: whether the execution was manual (manuallyExecute) rather than by the DON (execute). Null for 2.0 or when unknown. */
            manual: boolean | null;
            /** @description 2.0, when the transaction called the OffRamp's execute directly: the verifier addresses passed in the call. Null otherwise. */
            verifiers: components["schemas"]["EvmAddress"][] | null;
            /** @description 2.0, when the transaction called the OffRamp directly: whether a gas-limit override was supplied. Null otherwise. */
            gasLimitOverride: boolean | null;
        };
        /** @description One execution attempt: an ExecutionStateChanged event (ARCHITECTURE.md 20.4, 20.5). */
        ExecutionAttempt: {
            /** @description State 2 (success) is true, state 3 (failure) is false. */
            success: boolean;
            /**
             * Format: int64
             * @description Sequence number the event names.
             */
            sequenceNumber: number;
            offRamp: components["schemas"]["EvmAddress"];
            /** @description Return data of the event. 2.0: an error of the OffRamp, not the receiver's revert data. */
            returnData: components["schemas"]["HexBytes"];
            /** @description 1.6: the Merkle leaf (not the message id); null for 2.0. */
            messageHash: components["schemas"]["Hash32"] | (null);
            /** @description 1.6: gas used; null for 2.0. */
            gasUsed: components["schemas"]["DecimalString"] | (null);
            details: components["schemas"]["ExecutionDetails"];
        };
        /**
         * @description Kind of timeline entry (ARCHITECTURE.md 23.4). send; source_finality; commit (1.6); verification (2.0, never observable); execution (one per attempt).
         * @enum {string}
         */
        TimelineKind: "send" | "source_finality" | "commit" | "verification" | "execution";
        /**
         * @description done: seen or reached. pending: not reached yet (source finality). failed: a failed execution attempt. not_observable: the 2.0 verification step, which leaves nothing on either chain.
         * @enum {string}
         */
        TimelineStatus: "done" | "pending" | "failed" | "not_observable";
        /** @description One entry of a message's timeline, built from its event rows, including those that are no longer canonical (ARCHITECTURE.md 23.4). */
        TimelineEntry: {
            kind: components["schemas"]["TimelineKind"];
            status: components["schemas"]["TimelineStatus"];
            /** @description observed for send, commit and execution; inferred for source_finality; null for verification, which states that nothing can be seen. */
            provenance: components["schemas"]["Provenance"] | (null);
            /** @description For an entry that is an event row (send, commit, execution): false when its block is no longer canonical. Null for source_finality and verification, which are not event rows (ARCHITECTURE.md 23.4). */
            canonical: boolean | null;
            /** @description For an entry that is an event row: whether its block is at or below the chain's recorded finalized block. Null for source_finality and verification (ARCHITECTURE.md 23.4). */
            final: boolean | null;
            /** @description Block time for send, commit and execution. For source_finality, sourceReady.readyHeadTime: the source chain's clock when the service recorded the message ready, an upper bound only when sourceReady.witnessed is false; null while pending. Null for verification. */
            at: components["schemas"]["Timestamp"] | (null);
            /** @description Reference to the evidence; null for source_finality and verification. */
            ref: components["schemas"]["EvidenceRef"] | (never | null);
            /** @description source_finality only: the rule, its inputs, the two times and whether the moment was witnessed. */
            sourceReady: components["schemas"]["SourceReadiness"] | (never | null);
            /** @description commit only. */
            commit: components["schemas"]["CommitRoot"] | (never | null);
            /** @description execution only. */
            execution: components["schemas"]["ExecutionAttempt"] | (never | null);
            /** @description execution only: the anomaly that kept this execution from counting as an attempt (ARCHITECTURE.md 22.2); null when it counted. */
            anomaly: components["schemas"]["Anomaly"] | (null);
            /** @description Explanation of the entry. */
            detail: string;
        };
        /**
         * @description Decoded event (ARCHITECTURE.md 20.1).
         * @enum {string}
         */
        EventName: "CCIPMessageSent" | "CommitReportAccepted" | "ExecutionStateChanged";
        /** @description One event row of the message, canonical or not (ARCHITECTURE.md 22.1, 28.3). */
        EventRow: {
            chainSelector: components["schemas"]["ChainSelector"];
            /**
             * Format: int64
             * @description Block number.
             */
            blockNumber: number;
            blockHash: components["schemas"]["Hash32"];
            /**
             * Format: int64
             * @description Index of the log in its block.
             */
            logIndex: number;
            /**
             * Format: int64
             * @description Index of the root within a CommitReportAccepted log; null for other events.
             */
            rootIndex: number | null;
            txHash: components["schemas"]["Hash32"];
            /** @description The contract that emitted the log. */
            contract: components["schemas"]["EvmAddress"];
            eventName: components["schemas"]["EventName"];
            version: components["schemas"]["MessageVersion"];
            /** @description Whether the block is on the canonical chain. */
            canonical: boolean;
            /** @description Whether the block is at or below the chain's recorded finalized block. */
            final: boolean;
        };
        /** @description How far the service has seen the destination chain, which decides whether a message can be judged late (core.DestinationView, ARCHITECTURE.md 25.1). */
        DestinationView: {
            /** @description Whether the destination chain is configured and indexed. */
            indexed: boolean;
            /** @description Status of the destination chain; null when it is not indexed. */
            status: components["schemas"]["ChainStatus"] | (null);
            /** @description On the chain's clock: the service has read every log of every OffRamp the Router named in the blocks up to this time. Null when the service cannot say. */
            seenUntil: components["schemas"]["Timestamp"] | (null);
            /** @description The service's clock when it had seen that far. Null when seenUntil is. */
            seenAt: components["schemas"]["Timestamp"] | (null);
            /** @description Block time of the first block of the chain's live stream; null when there is none. */
            liveFrom: components["schemas"]["Timestamp"] | (null);
            /** @description The chain's coverage time (core.CoverageTime): the execution of a message sent before it may lie in blocks the service has not read. Null when unknown. */
            coverageFrom: components["schemas"]["Timestamp"] | (null);
            /** @description Whether an unfinished backfill raises the coverage time for now. */
            catchingUp: boolean;
            /** @description Whether the record of executions on the chain has a hole the service knows of: a quarantined execution log, or an OffRamp the service cannot read. */
            incomplete: boolean;
        };
        /** @description The lateness assessment with its inputs (core.AssessMessage, rule execution-delay/v1, ARCHITECTURE.md 25.1, 28.3). Always inferred. base, baseWitnessed, executionDue and stalledAt are set only when reason is assessed, and are null otherwise. */
        Expectations: {
            /**
             * @description Always inferred.
             * @enum {string}
             */
            provenance: "inferred";
            /**
             * @description The rule.
             * @enum {string}
             */
            rule: "execution-delay/v1";
            reason: components["schemas"]["AssessmentReason"];
            /** @description When the lateness clock started: sourceReady.readyHeadTime, on the source chain's clock. Nothing is estimated. */
            base: components["schemas"]["Timestamp"] | (null);
            /** @description Whether the service saw the message become ready. When false, base is an upper bound: the message may have been waiting longer than the assessment says, never less. */
            baseWitnessed: boolean | null;
            /** @description base plus the lane's delayedAfter. */
            executionDue: components["schemas"]["Timestamp"] | (null);
            /** @description base plus the lane's stalledAfter. */
            stalledAt: components["schemas"]["Timestamp"] | (null);
            /** @description The inputs of the rule that are not facts of the message itself. */
            inputs: {
                /**
                 * Format: int64
                 * @description The lane's delayedAfter threshold.
                 */
                delayedAfterSeconds: number;
                /**
                 * Format: int64
                 * @description The lane's stalledAfter threshold.
                 */
                stalledAfterSeconds: number;
                /**
                 * Format: int64
                 * @description 1.6: the OffRamp's permissionLessExecutionThresholdSeconds as last read, the input of the flag manual_execution_eligible; null when unknown or for 2.0.
                 */
                manualExecutionThresholdSeconds: number | null;
                destination: components["schemas"]["DestinationView"];
            };
        };
        /** @description One latency of a message in whole seconds. Present only when both ends are known (ARCHITECTURE.md 28.3). */
        Latency: {
            /**
             * Format: int64
             * @description The latency in whole seconds.
             */
            seconds: number;
            /** @description observed when both ends are block times of observed events; inferred when one end is sourceReady.readyHeadTime, because readiness comes from rule source-ready/v1. Either way the value is a difference of two block timestamps. */
            provenance: components["schemas"]["Provenance"];
            /** @description source-ready/v1 when inferred; null when observed. */
            rule: components["schemas"]["RuleId"] | (null);
            /** @description True only for executionAfterReady when the readiness was not witnessed: the true latency may be longer. */
            lowerBound: boolean;
        };
        /** @description The latencies of a message (ARCHITECTURE.md 28.3). */
        MessageLatency: {
            /** @description executedAt minus sentAt. Observed. */
            endToEnd: components["schemas"]["Latency"] | (never | null);
            /** @description committedAt minus sentAt (1.6). Observed. */
            commit: components["schemas"]["Latency"] | (never | null);
            /** @description sourceReady.readyHeadTime minus sentAt, two block times of the source chain. Present only when the readiness was witnessed. */
            sourceFinality: components["schemas"]["Latency"] | (never | null);
            /** @description executedAt minus sourceReady.readyHeadTime, zero when negative. With a readiness that was not witnessed it is a lower bound and lowerBound is true. */
            executionAfterReady: components["schemas"]["Latency"] | (never | null);
        };
        /**
         * @description Something the protocol rules out that the fold saw anyway (core.Anomaly, ARCHITECTURE.md 22.2). duplicate_send: more than one canonical send. selector_mismatch: an execution that names another source chain than the send, or was seen on another chain than its destination; it does not count. version_mismatch: an execution emitted by a contract of another family than the send's; it does not count. multiple_success: more than one successful execution.
         * @enum {string}
         */
        Anomaly: "duplicate_send" | "selector_mismatch" | "version_mismatch" | "multiple_success";
        /** @description One message: its summary and everything ARCHITECTURE.md 28.3 lists. */
        MessageDetail: {
            messageId: components["schemas"]["Hash32"];
            version: components["schemas"]["MessageVersion"];
            state: components["schemas"]["MessageState"];
            /** @description inferred for source_finalized, whose rule and inputs are in sourceReady; observed otherwise. */
            stateProvenance: components["schemas"]["Provenance"];
            dataSource: components["schemas"]["DataSource"];
            laneId: components["schemas"]["LaneId"];
            source: components["schemas"]["ChainRef"];
            dest: components["schemas"]["ChainRef"];
            /**
             * Format: int64
             * @description Sequence number (2.0: the message number). Null when the send was observed but its body could not be decoded.
             */
            sequenceNumber: number | null;
            /** @description The caller of the Router on the source chain; null when the send was not observed. */
            sender: components["schemas"]["EvmAddress"] | (null);
            /** @description The receiver in the destination chain's own encoding; null when the send was not observed or its body was not decoded. */
            receiver: components["schemas"]["HexBytes"] | (null);
            /** @description Block time of the send; null when the send was not observed. */
            sentAt: components["schemas"]["Timestamp"] | (null);
            /** @description The send; null when it was not observed. */
            send: components["schemas"]["SendPointer"] | (never | null);
            /** @description Source readiness with its rule, its two times, whether it was witnessed, and its inputs; null when the send was not observed. */
            sourceReady: components["schemas"]["SourceReadiness"] | (never | null);
            /** @description Block time of the commit (1.6); null when none was seen. */
            committedAt: components["schemas"]["Timestamp"] | (null);
            /** @description The commit root (1.6); null when none was seen. */
            commit: components["schemas"]["CommitPointer"] | (never | null);
            /** @description Block time of the successful execution; null when none was seen. */
            executedAt: components["schemas"]["Timestamp"] | (null);
            /** @description The deciding execution; null when no attempt was seen. */
            execution: components["schemas"]["ExecutionPointer"] | (never | null);
            /**
             * Format: int64
             * @description Canonical execution attempts.
             */
            attempts: number;
            /**
             * Format: int64
             * @description Canonical attempts that failed.
             */
            failedAttempts: number;
            /** @description Block time of the first attempt. */
            firstAttemptAt: components["schemas"]["Timestamp"] | (null);
            /** @description Block time of the last attempt. */
            lastAttemptAt: components["schemas"]["Timestamp"] | (null);
            /** @description Flags that apply now, in the order delayed, stalled, manual_execution_eligible, reorged (ARCHITECTURE.md 28.2). reorged is observed, the summary's own stored mark. The other three are the conclusions of rule execution-delay/v1, computed when the request is served; their inputs are in the message's own resource. They change as time passes without any event, and no stream hint announces it. */
            flags: components["schemas"]["MessageFlag"][];
            assessment: components["schemas"]["Assessment"];
            /** @description The block time of the send, or of the first attempt when the send was not observed. Lists are ordered by (orderingTime, messageId). */
            orderingTime: components["schemas"]["Timestamp"];
            /** @description When the summary last changed. */
            updatedAt: components["schemas"]["Timestamp"];
            /** @description What the send carried; null when the send was not observed. */
            sendDetails: components["schemas"]["SendDetails"] | (never | null);
            /** @description The timeline of ARCHITECTURE.md 23.4, in order: the send, source finality, the commit (1.6) or verification (2.0), and every execution attempt. */
            timeline: components["schemas"]["TimelineEntry"][];
            /** @description Every event row of the message, canonical or not. */
            events: components["schemas"]["EventRow"][];
            expectations: components["schemas"]["Expectations"];
            latency: components["schemas"]["MessageLatency"];
            /** @description Anomalies recorded by the fold. */
            anomalies: components["schemas"]["Anomaly"][];
        };
        /** @description The answer of each contract that can stop one side of a lane, as last read (ARCHITECTURE.md 21.3). null means unknown: never read, the call failed, or the contract is not known. null is never to be taken for enabled or not cursed. */
        LaneGates: {
            /** @description The ramp's own configuration enables the lane. */
            enabled: boolean | null;
            /** @description OnRamp only: the ramp's FeeQuoter has the destination enabled. Always null for an OffRamp. */
            feeQuoterEnabled: boolean | null;
            /** @description The ramp's RMN contract reports a curse on the remote chain. */
            cursed: boolean | null;
            /** @description The ramp's RMN contract reports a global curse. */
            globallyCursed: boolean | null;
            /** @description The contract the Router asks reports a global curse. */
            routerCursed: boolean | null;
        };
        /** @description The status of one ramp for one lane, as rule lane-status/v1 draws it from the gates (ARCHITECTURE.md 21.3). Inferred: read from the chain, but true only as of the block it was read at. */
        LaneSideStatus: {
            /**
             * @description Always inferred.
             * @enum {string}
             */
            provenance: "inferred";
            /**
             * @description The rule.
             * @enum {string}
             */
            rule: "lane-status/v1";
            /** @description The answers the rule used: its inputs. */
            gates: components["schemas"]["LaneGates"];
            /**
             * @description disabled when a configuration gate answered that it is; enabled when every configuration gate of the side answered and none said so; unknown otherwise.
             * @enum {string}
             */
            enabled: "enabled" | "disabled" | "unknown";
            /**
             * @description cursed when a curse gate answered that it is; not_cursed when all three answered and none said so; unknown otherwise.
             * @enum {string}
             */
            cursed: "cursed" | "not_cursed" | "unknown";
            /**
             * Format: int64
             * @description Block the gates were read at; null when never read.
             */
            blockNumber: number | null;
            /** @description When the gates were read; null when never read. */
            checkedAt: components["schemas"]["Timestamp"] | (null);
            /** @description Why an answer is unknown; null when every answer is known. */
            unknownReason: string | null;
        };
        /** @description An OnRamp or OffRamp serving a lane (tables contracts and lane_contracts, ARCHITECTURE.md 21.1, 21.4). */
        Ramp: {
            address: components["schemas"]["EvmAddress"];
            /** @description The chain the ramp is deployed on. */
            chainSelector: components["schemas"]["ChainSelector"];
            /** @description typeAndVersion() as the contract reported it; null when the call failed. */
            typeAndVersion: string | null;
            /** @description The contract family; null for an unsupported ramp. */
            family: components["schemas"]["MessageVersion"] | (null);
            /** @description Whether the ramp is of a supported family and is read. */
            supported: boolean;
            /**
             * @description Why the ramp is not read; null when it is supported. older_version: CCIP 1.5 or earlier. unknown_version: a type or version that is not known. unreadable: typeAndVersion() failed or did not parse. selector_mismatch: the ramp names another chain selector than the one configured for its chain.
             * @enum {string|null}
             */
            unsupportedReason: "older_version" | "unknown_version" | "unreadable" | "selector_mismatch" | null;
            /** @description Whether the Router names this ramp for the lane now (at the last discovery). */
            active: boolean;
            /** @description Whether the pair is confirmed: the Router named it at a final block. An unconfirmed ramp is not read yet. */
            confirmed: boolean;
            /** @description The status of the side as last read; null for a ramp whose status is not read: the remote chain is not watched, or the pair is not active or not confirmed. */
            status: components["schemas"]["LaneSideStatus"] | (never | null);
        };
        /** @description A count that depends on a flag (ARCHITECTURE.md 28.4). */
        LowerBoundCount: {
            /**
             * Format: int64
             * @description The count.
             */
            count: number;
            /** @description True when api.FlagScanLimit was reached for some lane, or when some lane could not be judged at all: the true count may be higher. A count of messages known to be late says nothing about those that cannot be judged. */
            lowerBound: boolean;
        };
        /** @description Median and 95th percentile of end-to-end latency in whole seconds, nearest rank. */
        LatencySummary: {
            /**
             * Format: int64
             * @description Median.
             */
            p50: number;
            /**
             * Format: int64
             * @description 95th percentile.
             */
            p95: number;
        };
        /** @description The figures of a lane for a window ending at the moment of the request (ARCHITECTURE.md 28.4). The counts select the messages whose orderingTime lies in the window. The two percentiles are those of the stage end_to_end for the same window, which selects by the time of the execution: a message sent before the window and executed within it is in the percentiles and not in the counts. */
        LaneCounts: {
            /**
             * Format: int64
             * @description Length of the window, ending at the moment of the request.
             */
            windowSeconds: number;
            /**
             * Format: int64
             * @description Messages whose orderingTime lies in the window.
             */
            messages: number;
            /**
             * Format: int64
             * @description Of those, messages not yet executed (states sent, source_finalized, committed and failed).
             */
            notExecuted: number;
            /**
             * Format: int64
             * @description Of those, messages in state failed.
             */
            failed: number;
            /** @description Of those, messages with the flag delayed as the request is served. */
            delayed: components["schemas"]["LowerBoundCount"];
            /** @description Median and 95th percentile of the stage end_to_end over the window, selected by the time of the execution; null when there is no sample. */
            endToEnd: components["schemas"]["LatencySummary"] | (never | null);
        };
        /** @description A lane: a pair of selectors, with the ramps that serve it and counts for a window (ARCHITECTURE.md 21.4, 28.4). */
        Lane: {
            id: components["schemas"]["LaneId"];
            source: components["schemas"]["ChainRef"];
            dest: components["schemas"]["ChainRef"];
            dataSource: components["schemas"]["DataSource"];
            /** @description The families of the lane's known ramps, OnRamps and OffRamps together. Empty while no ramp of the lane is known. */
            versions: components["schemas"]["MessageVersion"][];
            /** @description The OnRamps of the lane on the source chain, active or not. Empty when the source chain is not indexed. */
            onRamps: components["schemas"]["Ramp"][];
            /** @description The OffRamps of the lane on the destination chain, active or not; several can serve one source. Empty when the destination chain is not indexed. */
            offRamps: components["schemas"]["Ramp"][];
            counts: components["schemas"]["LaneCounts"];
        };
        /** @description A page of lanes, the union of the pairs in lane_contracts and lanes (ARCHITECTURE.md 21.4), sorted by source selector, then destination selector, both as unsigned integers (ARCHITECTURE.md 28.1). */
        LanePage: {
            /** @description The lanes. */
            items: components["schemas"]["Lane"][];
            /** @description Cursor of the next page; null when, and only when, the list has ended. Compare it with null: it is never empty. */
            nextCursor: string | null;
        };
        /** @description Messages in each state. */
        MessageStateCounts: {
            /**
             * Format: int64
             * @description Messages in state sent.
             */
            sent: number;
            /**
             * Format: int64
             * @description Messages in state source_finalized.
             */
            source_finalized: number;
            /**
             * Format: int64
             * @description Messages in state committed.
             */
            committed: number;
            /**
             * Format: int64
             * @description Messages in state failed.
             */
            failed: number;
            /**
             * Format: int64
             * @description Messages in state executed.
             */
            executed: number;
            /**
             * Format: int64
             * @description Messages in state orphaned.
             */
            orphaned: number;
        };
        /** @description Open incidents per severity. */
        SeverityCounts: {
            /**
             * Format: int64
             * @description Open incidents of severity info.
             */
            info: number;
            /**
             * Format: int64
             * @description Open incidents of severity warning.
             */
            warning: number;
            /**
             * Format: int64
             * @description Open incidents of severity critical.
             */
            critical: number;
        };
        /** @description Chains per status. */
        ChainStatusCounts: {
            /**
             * Format: int64
             * @description Chains with status syncing.
             */
            syncing: number;
            /**
             * Format: int64
             * @description Chains with status live.
             */
            live: number;
            /**
             * Format: int64
             * @description Chains with status degraded.
             */
            degraded: number;
            /**
             * Format: int64
             * @description Chains with status halted.
             */
            halted: number;
            /**
             * Format: int64
             * @description Chains with status unknown.
             */
            unknown: number;
        };
        /** @description The totals a landing page needs, over every stored message (ARCHITECTURE.md 28.4). */
        Overview: {
            dataMode: components["schemas"]["DataMode"];
            messagesByState: components["schemas"]["MessageStateCounts"];
            /**
             * Format: int64
             * @description Messages not yet executed.
             */
            notExecuted: number;
            /** @description Messages with the flag delayed. */
            delayed: components["schemas"]["LowerBoundCount"];
            /** @description Messages with the flag stalled. */
            stalled: components["schemas"]["LowerBoundCount"];
            openIncidents: components["schemas"]["SeverityCounts"];
            chains: components["schemas"]["ChainStatusCounts"];
        };
        /**
         * @description A latency (ARCHITECTURE.md 28.4). Every sample is a difference of two block timestamps, in whole seconds. end_to_end: exec_time - sent_at of executed messages whose send was observed, placed in the window by exec_time. source_finality: source_ready_head_time - sent_at of messages whose readiness was witnessed, placed by source_ready_head_time. commit: committed_at - sent_at of 1.6 messages with a commit and an observed send, placed by committed_at. execution_after_ready: exec_time - source_ready_head_time, zero when negative, of executed messages whose readiness was witnessed, placed by exec_time.
         * @enum {string}
         */
        LatencyStage: "end_to_end" | "source_finality" | "commit" | "execution_after_ready";
        /** @description Percentiles in whole seconds, nearest rank (percentile_disc): each is a value that was measured. null when there is no sample. */
        Percentiles: {
            /**
             * Format: int64
             * @description 50th percentile.
             */
            p50: number | null;
            /**
             * Format: int64
             * @description 90th percentile.
             */
            p90: number | null;
            /**
             * Format: int64
             * @description 95th percentile.
             */
            p95: number | null;
            /**
             * Format: int64
             * @description 99th percentile.
             */
            p99: number | null;
        };
        /** @description A cumulative histogram bucket. */
        HistogramBucket: {
            /**
             * @description Upper bound in seconds. The bounds are fixed (ARCHITECTURE.md 28.4).
             * @enum {number}
             */
            leSeconds: 5 | 10 | 30 | 60 | 120 | 300 | 600 | 900 | 1200 | 1800 | 3600 | 7200 | 14400 | 43200 | 86400;
            /**
             * Format: int64
             * @description Samples at or below the bound.
             */
            count: number;
        };
        /** @description The distribution of one latency for one lane or all lanes, over a window. A message counts in the window in which the later end of the interval falls. Computed from the stored times when the request is served (ARCHITECTURE.md 28.4). */
        LatencyStats: {
            dataMode: components["schemas"]["DataMode"];
            stage: components["schemas"]["LatencyStage"];
            /** @description inferred for source_finality and execution_after_ready, because the moment of readiness comes from rule source-ready/v1; observed for end_to_end and commit. Every sample is a difference of two block timestamps. */
            provenance: components["schemas"]["Provenance"];
            /** @description source-ready/v1 when inferred; null when observed. */
            rule: components["schemas"]["RuleId"] | (null);
            /**
             * Format: int64
             * @description Length of the window, ending at the moment of the request.
             */
            windowSeconds: number;
            /** @description The lane's source; null for all lanes. */
            sourceSelector: components["schemas"]["ChainSelector"] | (null);
            /** @description The lane's destination; null for all lanes. */
            destSelector: components["schemas"]["ChainSelector"] | (null);
            /**
             * Format: int64
             * @description Samples.
             */
            count: number;
            /**
             * Format: int64
             * @description Messages left out because their readiness was not witnessed, so its time is only a bound (ARCHITECTURE.md 22.3). Always 0 for end_to_end and commit.
             */
            unwitnessedExcluded: number;
            percentiles: components["schemas"]["Percentiles"];
            /** @description One cumulative bucket per fixed bound, ascending. Samples above the last bound are count minus the last bucket's count. */
            histogram: components["schemas"]["HistogramBucket"][];
        };
        /**
         * @description The incident kinds the alert evaluator owns (ARCHITECTURE.md 25.3); a subset of IncidentKind.
         * @enum {string}
         */
        AlertRuleKind: "messages_delayed" | "executions_failed" | "commit_unexecuted" | "finality_stalled" | "head_stalled" | "lane_cursed" | "lane_disabled";
        /**
         * @description A configured threshold of a rule (ARCHITECTURE.md 17, 25.3, 25.4): the alert parameter of the same name. delayedAfter, stalledAfter (per lane), delayedLookback: messages_delayed. failedAfter, failedLookback: executions_failed. commitExecutionBudget, commitLookback: commit_unexecuted. finalityStallAfter: finality_stalled, per chain. headStallAfter: head_stalled, per chain; zero means off.
         * @enum {string}
         */
        ThresholdName: "delayedAfter" | "stalledAfter" | "delayedLookback" | "failedAfter" | "failedLookback" | "commitExecutionBudget" | "commitLookback" | "finalityStallAfter" | "headStallAfter";
        /** @description One threshold value and where it applies. */
        Threshold: {
            name: components["schemas"]["ThresholdName"];
            /** @description The value in seconds. */
            seconds: number;
            /** @description The lane an override applies to; null when not lane-specific. */
            laneId: components["schemas"]["LaneId"] | (null);
            /** @description The chain the value applies to; null when not chain-specific. */
            chainSelector: components["schemas"]["ChainSelector"] | (null);
        };
        /** @description A rule of ARCHITECTURE.md 25.3 as configured. */
        AlertRule: {
            kind: components["schemas"]["AlertRuleKind"];
            /** @description Whether the rule is evaluated. */
            enabled: boolean;
            /** @description The rule's thresholds: a default (laneId and chainSelector null) and every override. Empty for a rule without thresholds. */
            thresholds: components["schemas"]["Threshold"][];
        };
        /** @description A delivery channel as configured (ARCHITECTURE.md 26, 29.1). Its URL and secret are never shown. */
        AlertChannel: {
            /** @description Channel name. */
            name: string;
            /**
             * @description Channel type.
             * @enum {string}
             */
            type: "log" | "webhook";
            /** @description The lowest severity the channel delivers. */
            minSeverity: components["schemas"]["Severity"];
            /** @description The incident kinds the channel delivers; every kind when the configuration names none. */
            kinds: components["schemas"]["IncidentKind"][];
            /** @description The data sources the channel delivers. */
            dataSources: components["schemas"]["DataSource"][];
        };
        /** @description The rules as configured, and the delivery channels (ARCHITECTURE.md 28.4). The configuration file is the only way to change them, and it bounds the lists, so they are returned whole, not paged (ARCHITECTURE.md 28.1). */
        AlertRuleList: {
            /** @description The rules, one per kind. */
            rules: components["schemas"]["AlertRule"][];
            /** @description The delivery channels. */
            channels: components["schemas"]["AlertChannel"][];
        };
        /**
         * @description The JSON document a webhook channel POSTs for one incident transition (ARCHITECTURE.md 26). The incident is read at delivery time, so a retry sends its current state; the transition, its time and the resolution are those of the announcement.
         * @example {
         *       "version": 1,
         *       "transition": "resolved",
         *       "transitionAt": "2026-12-11T10:31:30Z",
         *       "resolution": "cleared",
         *       "incident": {
         *         "id": "4",
         *         "kind": "executions_failed",
         *         "severity": "warning",
         *         "status": "resolved",
         *         "resolution": "cleared",
         *         "title": "Executions failed from Arbitrum One to Ethereum",
         *         "summary": "The destination OffRamp recorded a failed execution and no successful one followed for 10 minutes. A recorded failure need not be the message's fault (ARCHITECTURE.md 23.1).",
         *         "provenance": "inferred",
         *         "dataSource": "live",
         *         "laneId": "4949039107694359620-5009297550715157269",
         *         "openedAt": "2026-12-11T10:16:00Z",
         *         "updatedAt": "2026-12-11T10:31:30Z",
         *         "resolvedAt": "2026-12-11T10:31:30Z",
         *         "evidence": [
         *           {
         *             "label": "Affected messages",
         *             "value": "1"
         *           },
         *           {
         *             "label": "Oldest",
         *             "value": "0xd156a8d9a7b367e256c3542839c8473ddd5bc4138e37f9f21831091784dfacbe",
         *             "href": "/api/v1/messages/0xd156a8d9a7b367e256c3542839c8473ddd5bc4138e37f9f21831091784dfacbe"
         *           }
         *         ]
         *       },
         *       "dataSource": "live"
         *     }
         */
        AlertNotification: {
            /**
             * @description Version of this document.
             * @enum {integer}
             */
            version: 1;
            /**
             * @description What happened to the incident (core.IncidentTransition).
             * @enum {string}
             */
            transition: "opened" | "escalated" | "resolved";
            /** @description When the transition happened. */
            transitionAt: components["schemas"]["Timestamp"];
            /** @description For transition resolved: how the incident ended, cleared or expired. Null for the other transitions. */
            resolution: components["schemas"]["IncidentResolution"] | (null);
            /** @description The incident as the API serves it. */
            incident: components["schemas"]["Incident"];
            dataSource: components["schemas"]["DataSource"];
        };
        /**
         * @description A topic a client can subscribe to (core.HintTopic). chain: chain.updated. provider: provider.updated. sync: sync.updated. reorg: reorg.detected. incident: incident.updated. lane: lane.updated. messages: message.updated and messages.changed.
         * @enum {string}
         */
        StreamTopic: "chain" | "provider" | "sync" | "reorg" | "incident" | "lane" | "messages";
        /** @description Data of chain.updated: a chain's position or status changed. */
        ChainUpdatedEvent: {
            chainSelector: components["schemas"]["ChainSelector"];
        };
        /** @description Data of provider.updated: provider statuses of a chain were written. */
        ProviderUpdatedEvent: {
            chainSelector: components["schemas"]["ChainSelector"];
        };
        /** @description Data of sync.updated: a cursor of a chain moved. */
        SyncUpdatedEvent: {
            chainSelector: components["schemas"]["ChainSelector"];
        };
        /** @description Data of reorg.detected: a reorganisation was recorded. */
        ReorgDetectedEvent: {
            /** @description Id of the reorganisation, as Reorg.id. */
            reorgId: components["schemas"]["DecimalId"];
            chainSelector: components["schemas"]["ChainSelector"];
        };
        /** @description Data of incident.updated: an incident opened, changed or resolved. */
        IncidentUpdatedEvent: {
            /** @description Id of the incident, as Incident.id. */
            incidentId: components["schemas"]["DecimalId"];
        };
        /** @description Data of lane.updated: a lane's contracts or their status changed. */
        LaneUpdatedEvent: {
            laneId: components["schemas"]["LaneId"];
        };
        /** @description Data of message.updated: a summary changed. */
        MessageUpdatedEvent: {
            messageId: components["schemas"]["Hash32"];
            laneId: components["schemas"]["LaneId"];
        };
        /** @description Data of messages.changed: more summaries of a lane changed than one hint lists. */
        MessagesChangedEvent: {
            laneId: components["schemas"]["LaneId"];
            /**
             * Format: int64
             * @description How many summaries changed.
             */
            count: number;
        };
        /** @description Data of resync: hints may have been lost; the client fetches again what it shows. An empty object. */
        ResyncEvent: Record<string, never>;
    };
    responses: {
        /** @description An unknown query parameter, a malformed value, or a cursor used with other filters than the ones it was issued for (ARCHITECTURE.md 28.1). */
        BadRequest: {
            headers: {
                "X-Request-Id": components["headers"]["XRequestId"];
                "Cache-Control": components["headers"]["CacheControl"];
                [name: string]: unknown;
            };
            content: {
                /**
                 * @example {
                 *       "type": "about:blank",
                 *       "title": "Bad Request",
                 *       "status": 400,
                 *       "detail": "unknown query parameter: chain",
                 *       "instance": "/api/v1/messages",
                 *       "requestId": "req-0123456789"
                 *     }
                 */
                "application/problem+json": components["schemas"]["Problem"];
            };
        };
        /** @description No such object. */
        NotFound: {
            headers: {
                "X-Request-Id": components["headers"]["XRequestId"];
                "Cache-Control": components["headers"]["CacheControl"];
                [name: string]: unknown;
            };
            content: {
                /**
                 * @example {
                 *       "type": "about:blank",
                 *       "title": "Not Found",
                 *       "status": 404,
                 *       "detail": "no message with this id",
                 *       "instance": "/api/v1/messages/0xeb38d9867a324fd06bcfb90bc59af58c7ce0ed4951bbd3fe149f612e85a8e067",
                 *       "requestId": "req-0123456789"
                 *     }
                 */
                "application/problem+json": components["schemas"]["Problem"];
            };
        };
        /** @description Every event stream this process may hold is open (api.StreamMaxClients, ARCHITECTURE.md 28.6). */
        StreamUnavailable: {
            headers: {
                "X-Request-Id": components["headers"]["XRequestId"];
                "Cache-Control": components["headers"]["CacheControl"];
                "Retry-After": components["headers"]["RetryAfter"];
                [name: string]: unknown;
            };
            content: {
                /**
                 * @example {
                 *       "type": "about:blank",
                 *       "title": "Service Unavailable",
                 *       "status": 503,
                 *       "detail": "no event stream is free; retry later",
                 *       "instance": "/api/v1/stream",
                 *       "requestId": "req-0123456789"
                 *     }
                 */
                "application/problem+json": components["schemas"]["Problem"];
            };
        };
        /** @description Any other error, including a request that ran out of api.QueryTimeout. */
        Error: {
            headers: {
                "X-Request-Id": components["headers"]["XRequestId"];
                "Cache-Control": components["headers"]["CacheControl"];
                [name: string]: unknown;
            };
            content: {
                /**
                 * @example {
                 *       "type": "about:blank",
                 *       "title": "Internal Server Error",
                 *       "status": 500,
                 *       "detail": "the request could not be completed",
                 *       "instance": "/api/v1/lanes",
                 *       "requestId": "req-0123456789"
                 *     }
                 */
                "application/problem+json": components["schemas"]["Problem"];
            };
        };
    };
    parameters: {
        /** @description Chain selector, in the range 1 to 18446744073709551615. A malformed selector, or one of 20 digits above that range, is 400. */
        ChainSelectorPath: components["schemas"]["ChainSelector"];
        /** @description Only items of this chain. */
        ChainSelectorQuery: components["schemas"]["ChainSelector"];
        /** @description Most items in one page. A page can be shorter than limit, or empty, and still have a nextCursor (ARCHITECTURE.md 28.1). */
        Limit: number;
        /** @description The nextCursor of the previous page. It is opaque: it encodes the sort key of the last row the server examined, which need not be a row it returned, and a digest of the filters. A cursor used with other filters is 400 (ARCHITECTURE.md 28.1). */
        Cursor: string;
        /** @description Incident id, in the range 1 to 9223372036854775807. A malformed id, or one of 19 digits above that range, is 400. */
        IncidentId: components["schemas"]["DecimalId"];
        /** @description Message id. */
        MessageId: components["schemas"]["Hash32"];
        /** @description Length of the window, in seconds, that ends at the moment of the request. At most 30 days (ARCHITECTURE.md 28.4). */
        WindowSeconds: number;
    };
    requestBodies: never;
    headers: {
        /** @description Unique id of this request, for support and log correlation (ARCHITECTURE.md 28.1). */
        XRequestId: string;
        /** @description Always no-store: every answer reflects the database at the moment of the request (ARCHITECTURE.md 28.1). */
        CacheControl: "no-store";
        /** @description Seconds after which the client may try again. */
        RetryAfter: number;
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
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "name": "ccip-sentinel",
                     *       "version": "1.0.0",
                     *       "commit": "89ad02f",
                     *       "builtAt": "2026-12-10T18:00:00Z",
                     *       "startedAt": "2026-12-11T06:00:04Z",
                     *       "schemaVersion": 2,
                     *       "dataMode": "live",
                     *       "notice": "CCIP Sentinel is an independent open-source project and is not affiliated with Chainlink Labs.",
                     *       "apiVersion": "v1"
                     *     }
                     */
                    "application/json": components["schemas"]["Meta"];
                };
            };
            400: components["responses"]["BadRequest"];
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
            /** @description Every configured chain. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    "Cache-Control": components["headers"]["CacheControl"];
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
                     *           "displayName": "Ethereum",
                     *           "family": "evm",
                     *           "networkType": "mainnet",
                     *           "dataSource": "live",
                     *           "enabled": true,
                     *           "finality": {
                     *             "mode": "tag",
                     *             "safeTag": true,
                     *             "source": "preset",
                     *             "expectedFinalitySeconds": 960
                     *           },
                     *           "status": "live",
                     *           "head": {
                     *             "number": 21400625,
                     *             "hash": "0x89e568db1d0183de6f971f561e182a0f23d32ce91cb1f11d30e32f12764401cb",
                     *             "timestamp": "2026-12-11T10:45:11Z",
                     *             "observedAt": "2026-12-11T10:45:13Z"
                     *           },
                     *           "safe": {
                     *             "number": 21400593,
                     *             "hash": "0xd47c46e39028455149c17e4d400e21d8fb6f998abd38a0a8bf8f188cf4087ad7"
                     *           },
                     *           "finalized": {
                     *             "number": 21400560,
                     *             "hash": "0x40c0de06b577e937d02ff29760fc394473ce3830169cde341d5a193d149142f4",
                     *             "timestamp": "2026-12-11T10:32:11Z",
                     *             "observedAt": "2026-12-11T10:32:19Z"
                     *           },
                     *           "verifiedThrough": 21400499,
                     *           "ingest": {
                     *             "nextBlock": 21400626,
                     *             "lagBlocks": 0
                     *           },
                     *           "providersHealthy": 2,
                     *           "providersTotal": 2,
                     *           "updatedAt": "2026-12-11T10:45:13Z"
                     *         },
                     *         {
                     *           "chainId": 42161,
                     *           "selector": "4949039107694359620",
                     *           "name": "arbitrum-mainnet",
                     *           "displayName": "Arbitrum One",
                     *           "family": "evm",
                     *           "networkType": "mainnet",
                     *           "dataSource": "live",
                     *           "enabled": true,
                     *           "finality": {
                     *             "mode": "tag",
                     *             "safeTag": true,
                     *             "source": "preset",
                     *             "expectedFinalitySeconds": 1140
                     *           },
                     *           "status": "live",
                     *           "head": {
                     *             "number": 301280016,
                     *             "hash": "0x00ffe9305f71bb82ad1e2271085d4bab63e2b8e53486ae05be535e79f07c1fc9",
                     *             "timestamp": "2026-12-11T10:45:15Z",
                     *             "observedAt": "2026-12-11T10:45:16Z"
                     *           },
                     *           "safe": {
                     *             "number": 301278900,
                     *             "hash": "0x148d48caf461276116019a5382ebe0df8802b9332ea0e6e0933b1369fa582db4"
                     *           },
                     *           "finalized": {
                     *             "number": 301275396,
                     *             "hash": "0x9a1fcc5fe8900f0515ed2a97a6f79e4cb07c20d1052fae0dd38ae9896a78e0d0",
                     *             "timestamp": "2026-12-11T10:26:00Z",
                     *             "observedAt": "2026-12-11T10:26:03Z"
                     *           },
                     *           "verifiedThrough": 301274000,
                     *           "ingest": {
                     *             "nextBlock": 301280017,
                     *             "lagBlocks": 0
                     *           },
                     *           "providersHealthy": 2,
                     *           "providersTotal": 2,
                     *           "lastReorgAt": "2026-12-11T09:19:06Z",
                     *           "updatedAt": "2026-12-11T10:45:16Z"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["ChainList"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    getChain: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Chain selector, in the range 1 to 18446744073709551615. A malformed selector, or one of 20 digits above that range, is 400. */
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
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "chainId": 42161,
                     *       "selector": "4949039107694359620",
                     *       "name": "arbitrum-mainnet",
                     *       "displayName": "Arbitrum One",
                     *       "family": "evm",
                     *       "networkType": "mainnet",
                     *       "dataSource": "live",
                     *       "enabled": true,
                     *       "finality": {
                     *         "mode": "tag",
                     *         "safeTag": true,
                     *         "source": "preset",
                     *         "expectedFinalitySeconds": 1140
                     *       },
                     *       "status": "live",
                     *       "head": {
                     *         "number": 301280016,
                     *         "hash": "0x00ffe9305f71bb82ad1e2271085d4bab63e2b8e53486ae05be535e79f07c1fc9",
                     *         "timestamp": "2026-12-11T10:45:15Z",
                     *         "observedAt": "2026-12-11T10:45:16Z"
                     *       },
                     *       "safe": {
                     *         "number": 301278900,
                     *         "hash": "0x148d48caf461276116019a5382ebe0df8802b9332ea0e6e0933b1369fa582db4"
                     *       },
                     *       "finalized": {
                     *         "number": 301275396,
                     *         "hash": "0x9a1fcc5fe8900f0515ed2a97a6f79e4cb07c20d1052fae0dd38ae9896a78e0d0",
                     *         "timestamp": "2026-12-11T10:26:00Z",
                     *         "observedAt": "2026-12-11T10:26:03Z"
                     *       },
                     *       "verifiedThrough": 301274000,
                     *       "ingest": {
                     *         "nextBlock": 301280017,
                     *         "lagBlocks": 0
                     *       },
                     *       "providersHealthy": 2,
                     *       "providersTotal": 2,
                     *       "lastReorgAt": "2026-12-11T09:19:06Z",
                     *       "updatedAt": "2026-12-11T10:45:16Z"
                     *     }
                     */
                    "application/json": components["schemas"]["Chain"];
                };
            };
            400: components["responses"]["BadRequest"];
            404: components["responses"]["NotFound"];
            default: components["responses"]["Error"];
        };
    };
    listProviders: {
        parameters: {
            query?: {
                /** @description Only items of this chain. */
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
                    "Cache-Control": components["headers"]["CacheControl"];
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
                     *           "name": "publicnode",
                     *           "host": "https://ethereum-rpc.publicnode.com",
                     *           "state": "healthy",
                     *           "circuit": "closed",
                     *           "latencyMs": {
                     *             "p50": 84,
                     *             "p95": 231
                     *           },
                     *           "successRate": 0.998,
                     *           "requestsPerMinute": 118,
                     *           "rateLimitedCount": 0,
                     *           "consecutiveFailures": 0,
                     *           "headNumber": 21400625,
                     *           "headLagBlocks": 0,
                     *           "supportsFinalizedTag": true,
                     *           "lastSuccessAt": "2026-12-11T10:45:13Z",
                     *           "lastError": {
                     *             "kind": "rate_limited",
                     *             "message": "429 Too Many Requests",
                     *             "at": "2026-12-11T10:12:40Z"
                     *           },
                     *           "windowSeconds": 300,
                     *           "updatedAt": "2026-12-11T10:45:13Z"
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
                /** @description Only items of this chain. */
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
                    "Cache-Control": components["headers"]["CacheControl"];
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
                     *           "fromBlock": 21378000,
                     *           "toBlock": null,
                     *           "nextBlock": 21400626,
                     *           "status": "active",
                     *           "haltKind": null,
                     *           "statusReason": null,
                     *           "percent": null,
                     *           "blocksPerSecond": null,
                     *           "etaSeconds": null,
                     *           "createdAt": "2026-12-08T00:00:02Z",
                     *           "updatedAt": "2026-12-11T10:45:13Z"
                     *         },
                     *         {
                     *           "chainSelector": "4949039107694359620",
                     *           "chainId": 42161,
                     *           "dataSource": "live",
                     *           "stream": "backfill-1",
                     *           "kind": "backfill",
                     *           "fromBlock": 300000000,
                     *           "toBlock": 300999999,
                     *           "nextBlock": 300600000,
                     *           "status": "active",
                     *           "haltKind": null,
                     *           "statusReason": null,
                     *           "percent": 60,
                     *           "blocksPerSecond": 100,
                     *           "etaSeconds": 4000,
                     *           "createdAt": "2026-12-11T09:05:00Z",
                     *           "updatedAt": "2026-12-11T10:45:00Z"
                     *         },
                     *         {
                     *           "chainSelector": "4949039107694359620",
                     *           "chainId": 42161,
                     *           "dataSource": "live",
                     *           "stream": "backfill-0",
                     *           "kind": "backfill",
                     *           "fromBlock": 299000000,
                     *           "toBlock": 299999999,
                     *           "nextBlock": 299400000,
                     *           "status": "halted",
                     *           "haltKind": "range_failed",
                     *           "statusReason": "blocks 299400000-299400099: every provider answered with an error; retried every minute",
                     *           "percent": 40,
                     *           "blocksPerSecond": 50,
                     *           "etaSeconds": null,
                     *           "createdAt": "2026-12-11T06:00:00Z",
                     *           "updatedAt": "2026-12-11T08:13:20Z"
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
                /** @description Only items of this chain. */
                chainSelector?: components["parameters"]["ChainSelectorQuery"];
                /** @description Most items in one page. A page can be shorter than limit, or empty, and still have a nextCursor (ARCHITECTURE.md 28.1). */
                limit?: components["parameters"]["Limit"];
                /** @description The nextCursor of the previous page. It is opaque: it encodes the sort key of the last row the server examined, which need not be a row it returned, and a digest of the filters. A cursor used with other filters is 400 (ARCHITECTURE.md 28.1). */
                cursor?: components["parameters"]["Cursor"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description A page of reorganisations. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "id": "17",
                     *           "chainSelector": "4949039107694359620",
                     *           "chainId": 42161,
                     *           "dataSource": "live",
                     *           "detectedAt": "2026-12-11T09:19:06Z",
                     *           "depth": 4,
                     *           "ancestor": {
                     *             "number": 301259320,
                     *             "hash": "0x996833f0db9f08ee4c407d047f7920a8afae985cf1c7649b12a6920d2fb670b0"
                     *           },
                     *           "oldTip": {
                     *             "number": 301259324,
                     *             "hash": "0xd95587c2c5382796aebb367dab86827bb4a99f3c26c0de5a3782a3a6cf094186"
                     *           },
                     *           "newHead": {
                     *             "number": 301259330,
                     *             "hash": "0xa8219097a2f83e62c7207ccefcba9bfa184e61f1513381b7b9288f7cb6359926"
                     *           },
                     *           "blocksOrphaned": 1,
                     *           "logsOrphaned": 1,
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
                /** @description Only items of this chain. */
                chainSelector?: components["parameters"]["ChainSelectorQuery"];
                /** @description Most items in one page. A page can be shorter than limit, or empty, and still have a nextCursor (ARCHITECTURE.md 28.1). */
                limit?: components["parameters"]["Limit"];
                /** @description The nextCursor of the previous page. It is opaque: it encodes the sort key of the last row the server examined, which need not be a row it returned, and a digest of the filters. A cursor used with other filters is 400 (ARCHITECTURE.md 28.1). */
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
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "id": "42",
                     *           "chainSelector": "5009297550715157269",
                     *           "chainId": 1,
                     *           "dataSource": "live",
                     *           "fromBlock": 21400000,
                     *           "toBlock": 21400499,
                     *           "checkedAt": "2026-12-11T10:33:00Z",
                     *           "logsStored": 1184,
                     *           "logsRefetched": 1184,
                     *           "missing": 0,
                     *           "extra": 0,
                     *           "outcome": "match"
                     *         }
                     *       ],
                     *       "nextCursor": "eyJrIjoiNDIifQ"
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
                status?: components["schemas"]["IncidentStatus"];
                /** @description Only incidents with this severity. */
                severity?: components["schemas"]["Severity"];
                /** @description Only items of this chain. */
                chainSelector?: components["parameters"]["ChainSelectorQuery"];
                /** @description Only incidents of this kind. */
                kind?: components["schemas"]["IncidentKind"];
                /** @description Most items in one page. A page can be shorter than limit, or empty, and still have a nextCursor (ARCHITECTURE.md 28.1). */
                limit?: components["parameters"]["Limit"];
                /** @description The nextCursor of the previous page. It is opaque: it encodes the sort key of the last row the server examined, which need not be a row it returned, and a digest of the filters. A cursor used with other filters is 400 (ARCHITECTURE.md 28.1). */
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
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "id": "5",
                     *           "kind": "messages_delayed",
                     *           "severity": "warning",
                     *           "status": "open",
                     *           "resolution": null,
                     *           "title": "Messages delayed from Ethereum to Arbitrum One",
                     *           "summary": "1 message of the lane is past its execution due time.",
                     *           "provenance": "inferred",
                     *           "dataSource": "live",
                     *           "laneId": "5009297550715157269-4949039107694359620",
                     *           "openedAt": "2026-12-11T10:42:00Z",
                     *           "updatedAt": "2026-12-11T10:45:00Z",
                     *           "evidence": [
                     *             {
                     *               "label": "Affected messages",
                     *               "value": "1"
                     *             },
                     *             {
                     *               "label": "Oldest",
                     *               "value": "0x3e1acbdaf2b0f132dfc4671e7ece9a444d8a39f108c8e27c368b4c9235a50e0b",
                     *               "href": "/api/v1/messages/0x3e1acbdaf2b0f132dfc4671e7ece9a444d8a39f108c8e27c368b4c9235a50e0b"
                     *             },
                     *             {
                     *               "label": "Rule",
                     *               "value": "execution-delay/v1"
                     *             }
                     *           ]
                     *         },
                     *         {
                     *           "id": "4",
                     *           "kind": "executions_failed",
                     *           "severity": "warning",
                     *           "status": "resolved",
                     *           "resolution": "cleared",
                     *           "title": "Executions failed from Arbitrum One to Ethereum",
                     *           "summary": "The destination OffRamp recorded a failed execution and no successful one followed for 10 minutes. A recorded failure need not be the message's fault (ARCHITECTURE.md 23.1).",
                     *           "provenance": "inferred",
                     *           "dataSource": "live",
                     *           "laneId": "4949039107694359620-5009297550715157269",
                     *           "openedAt": "2026-12-11T10:16:00Z",
                     *           "updatedAt": "2026-12-11T10:31:30Z",
                     *           "resolvedAt": "2026-12-11T10:31:30Z",
                     *           "evidence": [
                     *             {
                     *               "label": "Affected messages",
                     *               "value": "1"
                     *             },
                     *             {
                     *               "label": "Oldest",
                     *               "value": "0xd156a8d9a7b367e256c3542839c8473ddd5bc4138e37f9f21831091784dfacbe",
                     *               "href": "/api/v1/messages/0xd156a8d9a7b367e256c3542839c8473ddd5bc4138e37f9f21831091784dfacbe"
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
                /** @description Incident id, in the range 1 to 9223372036854775807. A malformed id, or one of 19 digits above that range, is 400. */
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
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "id": "5",
                     *       "kind": "messages_delayed",
                     *       "severity": "warning",
                     *       "status": "open",
                     *       "resolution": null,
                     *       "title": "Messages delayed from Ethereum to Arbitrum One",
                     *       "summary": "1 message of the lane is past its execution due time.",
                     *       "provenance": "inferred",
                     *       "dataSource": "live",
                     *       "laneId": "5009297550715157269-4949039107694359620",
                     *       "openedAt": "2026-12-11T10:42:00Z",
                     *       "updatedAt": "2026-12-11T10:45:00Z",
                     *       "evidence": [
                     *         {
                     *           "label": "Affected messages",
                     *           "value": "1"
                     *         },
                     *         {
                     *           "label": "Oldest",
                     *           "value": "0x3e1acbdaf2b0f132dfc4671e7ece9a444d8a39f108c8e27c368b4c9235a50e0b",
                     *           "href": "/api/v1/messages/0x3e1acbdaf2b0f132dfc4671e7ece9a444d8a39f108c8e27c368b4c9235a50e0b"
                     *         },
                     *         {
                     *           "label": "Rule",
                     *           "value": "execution-delay/v1"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["Incident"];
                };
            };
            400: components["responses"]["BadRequest"];
            404: components["responses"]["NotFound"];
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
                /** @description Messages in any of these states. Without it, every state except orphaned. */
                state?: components["schemas"]["MessageState"][];
                /** @description Messages that have all of these flags. */
                flag?: components["schemas"]["MessageFlag"][];
                /** @description Only messages of this version. */
                version?: components["schemas"]["MessageVersion"];
                /** @description Exact match on the sender. */
                sender?: components["schemas"]["EvmAddress"];
                /** @description Exact match on the stored receiver bytes. A 20-byte receiver also matches the same address left-padded to 32 bytes, which is how a 1.6 send names an EVM receiver. */
                receiver?: components["schemas"]["HexBytes"];
                /** @description The message was sent, committed or executed in this transaction. */
                txHash?: components["schemas"]["Hash32"];
                /** @description orderingTime at or after this time, in UTC with a trailing Z. */
                sentAfter?: components["schemas"]["Timestamp"];
                /** @description orderingTime before this time, in UTC with a trailing Z. A request whose sentAfter is not before its sentBefore selects nothing and is answered 400. */
                sentBefore?: components["schemas"]["Timestamp"];
                /** @description Search. 32 bytes of hex: a message id or a transaction hash. 20 bytes: a sender or receiver. The hex is lowercase and 0x-prefixed: the API accepts lowercase only, and does not fold the case of what it is given, so an address in its checksum (mixed-case) form or a hash in uppercase is 400, like anything else that does not match the pattern. A client that takes such input from a person lowercases it before sending it. */
                q?: string;
                /** @description sentAt_desc (default) and sentAt_asc order by (orderingTime, messageId). updatedAt_desc orders by (updatedAt, messageId); it exists to follow changes and takes no other filter: with any parameter besides limit and cursor the answer is 400, because no index serves the combination (ARCHITECTURE.md 28.2). */
                sort?: "sentAt_desc" | "sentAt_asc" | "updatedAt_desc";
                /** @description Most items in one page. A page can be shorter than limit, or empty, and still have a nextCursor (ARCHITECTURE.md 28.1). */
                limit?: components["parameters"]["Limit"];
                /** @description The nextCursor of the previous page. It is opaque: it encodes the sort key of the last row the server examined, which need not be a row it returned, and a digest of the filters. A cursor used with other filters is 400 (ARCHITECTURE.md 28.1). */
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
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "messageId": "0x3e1acbdaf2b0f132dfc4671e7ece9a444d8a39f108c8e27c368b4c9235a50e0b",
                     *           "version": "2.0",
                     *           "state": "source_finalized",
                     *           "stateProvenance": "inferred",
                     *           "dataSource": "live",
                     *           "laneId": "5009297550715157269-4949039107694359620",
                     *           "source": {
                     *             "selector": "5009297550715157269",
                     *             "indexed": true,
                     *             "chainId": 1,
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum",
                     *             "dataSource": "live"
                     *           },
                     *           "dest": {
                     *             "selector": "4949039107694359620",
                     *             "indexed": true,
                     *             "chainId": 42161,
                     *             "name": "arbitrum-mainnet",
                     *             "displayName": "Arbitrum One",
                     *             "dataSource": "live"
                     *           },
                     *           "sequenceNumber": 4219,
                     *           "sender": "0x4f5d045c8223f3cfe6c39e7d0a9b112559f814db",
                     *           "receiver": "0xbb817b9b1edec161669a5390793ee0f589b06011",
                     *           "sentAt": "2026-12-11T10:00:11Z",
                     *           "send": {
                     *             "chainSelector": "5009297550715157269",
                     *             "blockNumber": 21400400,
                     *             "blockHash": "0x6bb725ff391e2ad98340fae37da2dc4d08c6646834423b49409ec3d3d15b9ebe",
                     *             "logIndex": 31,
                     *             "txHash": "0xb17b795760a39ca90f656da78caad9e7dc9f9a853138e86de519cdea16d00ed4",
                     *             "at": "2026-12-11T10:00:11Z",
                     *             "final": true
                     *           },
                     *           "sourceReady": {
                     *             "provenance": "inferred",
                     *             "rule": "source-ready/v1",
                     *             "ready": true,
                     *             "readyBy": "finalized",
                     *             "readyBlockNumber": 21400416,
                     *             "readyHeadTime": "2026-12-11T10:16:40Z",
                     *             "readyObservedAt": "2026-12-11T10:16:42Z",
                     *             "witnessed": true,
                     *             "inputs": {
                     *               "sendChainSelector": "5009297550715157269",
                     *               "sendBlockNumber": 21400400,
                     *               "requestedFinality": {
                     *                 "mode": "finalized",
                     *                 "depth": null,
                     *                 "raw": "0x00000000"
                     *               },
                     *               "finalityPolicy": {
                     *                 "mode": "tag",
                     *                 "safeTag": true,
                     *                 "source": "preset",
                     *                 "expectedFinalitySeconds": 960
                     *               }
                     *             }
                     *           },
                     *           "committedAt": null,
                     *           "commit": null,
                     *           "executedAt": null,
                     *           "execution": null,
                     *           "attempts": 0,
                     *           "failedAttempts": 0,
                     *           "firstAttemptAt": null,
                     *           "lastAttemptAt": null,
                     *           "flags": [
                     *             "delayed"
                     *           ],
                     *           "assessment": {
                     *             "provenance": "inferred",
                     *             "rule": "execution-delay/v1",
                     *             "reason": "assessed"
                     *           },
                     *           "orderingTime": "2026-12-11T10:00:11Z",
                     *           "updatedAt": "2026-12-11T10:32:40Z"
                     *         },
                     *         {
                     *           "messageId": "0xd156a8d9a7b367e256c3542839c8473ddd5bc4138e37f9f21831091784dfacbe",
                     *           "version": "2.0",
                     *           "state": "executed",
                     *           "stateProvenance": "observed",
                     *           "dataSource": "live",
                     *           "laneId": "4949039107694359620-5009297550715157269",
                     *           "source": {
                     *             "selector": "4949039107694359620",
                     *             "indexed": true,
                     *             "chainId": 42161,
                     *             "name": "arbitrum-mainnet",
                     *             "displayName": "Arbitrum One",
                     *             "dataSource": "live"
                     *           },
                     *           "dest": {
                     *             "selector": "5009297550715157269",
                     *             "indexed": true,
                     *             "chainId": 1,
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum",
                     *             "dataSource": "live"
                     *           },
                     *           "sequenceNumber": 1907,
                     *           "sender": "0x058227ede9c3db0c2456c672e0536b9a583448f0",
                     *           "receiver": "0xe049f955488de77292dbf2a2edf6c19d987283a3",
                     *           "sentAt": "2026-12-11T09:48:51Z",
                     *           "send": {
                     *             "chainSelector": "4949039107694359620",
                     *             "blockNumber": 301266480,
                     *             "blockHash": "0x4c95fea9dd9cdee696f515d9b33f658f08ab4d34be5b0075a83cbad469c5d7c1",
                     *             "logIndex": 3,
                     *             "txHash": "0x0eda5e6b0e83240b69f3bba8bf3d1951795baa4a7239437ddfb7820934daf974",
                     *             "at": "2026-12-11T09:48:51Z",
                     *             "final": true
                     *           },
                     *           "sourceReady": {
                     *             "provenance": "inferred",
                     *             "rule": "source-ready/v1",
                     *             "ready": true,
                     *             "readyBy": "finalized",
                     *             "readyBlockNumber": 301270100,
                     *             "readyHeadTime": "2026-12-11T10:04:10Z",
                     *             "readyObservedAt": "2026-12-11T10:04:12Z",
                     *             "witnessed": false,
                     *             "inputs": {
                     *               "sendChainSelector": "4949039107694359620",
                     *               "sendBlockNumber": 301266480,
                     *               "requestedFinality": {
                     *                 "mode": "finalized",
                     *                 "depth": null,
                     *                 "raw": "0x00000000"
                     *               },
                     *               "finalityPolicy": {
                     *                 "mode": "tag",
                     *                 "safeTag": true,
                     *                 "source": "preset",
                     *                 "expectedFinalitySeconds": 1140
                     *               }
                     *             }
                     *           },
                     *           "committedAt": null,
                     *           "commit": null,
                     *           "executedAt": "2026-12-11T10:30:47Z",
                     *           "execution": {
                     *             "chainSelector": "5009297550715157269",
                     *             "blockNumber": 21400553,
                     *             "blockHash": "0xbaa0c57d07a762b62db172b1c5c266ec34b98c2eb267fa54df2934f39e6dfab5",
                     *             "logIndex": 21,
                     *             "txHash": "0xb9126ca9f2427027b17d28afa9fcd0cd2f3de3d28193eea603f18fca608f8c26",
                     *             "at": "2026-12-11T10:30:47Z",
                     *             "final": true,
                     *             "success": true,
                     *             "offRamp": "0x6fac13fabcf490da93b254d7ab477640754e4717"
                     *           },
                     *           "attempts": 2,
                     *           "failedAttempts": 1,
                     *           "firstAttemptAt": "2026-12-11T10:05:23Z",
                     *           "lastAttemptAt": "2026-12-11T10:30:47Z",
                     *           "flags": [],
                     *           "assessment": {
                     *             "provenance": "inferred",
                     *             "rule": "execution-delay/v1",
                     *             "reason": "executed"
                     *           },
                     *           "orderingTime": "2026-12-11T09:48:51Z",
                     *           "updatedAt": "2026-12-11T10:44:02Z"
                     *         },
                     *         {
                     *           "messageId": "0x4af1f8bab655f6e568ca1f88f274436c6a8ca1b180bb91dace7543fb53db125a",
                     *           "version": "1.6",
                     *           "state": "executed",
                     *           "stateProvenance": "observed",
                     *           "dataSource": "live",
                     *           "laneId": "124615329519749607-5009297550715157269",
                     *           "source": {
                     *             "selector": "124615329519749607",
                     *             "indexed": false,
                     *             "chainId": null,
                     *             "name": null,
                     *             "displayName": null,
                     *             "dataSource": null
                     *           },
                     *           "dest": {
                     *             "selector": "5009297550715157269",
                     *             "indexed": true,
                     *             "chainId": 1,
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum",
                     *             "dataSource": "live"
                     *           },
                     *           "sequenceNumber": 8812,
                     *           "sender": null,
                     *           "receiver": null,
                     *           "sentAt": null,
                     *           "send": null,
                     *           "sourceReady": null,
                     *           "committedAt": "2026-12-11T09:40:11Z",
                     *           "commit": {
                     *             "chainSelector": "5009297550715157269",
                     *             "blockNumber": 21400300,
                     *             "blockHash": "0xa9bf1ba8b91ec502fee771fadf539d9ad8af67eb080ad00ee698bb75f8d536bd",
                     *             "logIndex": 88,
                     *             "txHash": "0x72e96361800ac2b2416cd3a6b028037bfcfb512d8144b807550e8cc6cd793b1e",
                     *             "at": "2026-12-11T09:40:11Z",
                     *             "final": true,
                     *             "rootIndex": 0
                     *           },
                     *           "executedAt": "2026-12-11T09:41:35Z",
                     *           "execution": {
                     *             "chainSelector": "5009297550715157269",
                     *             "blockNumber": 21400307,
                     *             "blockHash": "0x4b83e5d922601982bc955b3048c57c0ce93c1c6f391e6f626d60a9635f82525d",
                     *             "logIndex": 143,
                     *             "txHash": "0xbee355e61ce68d006ad50b4ef112412286a46663c4721480f0f6cc563747f5cc",
                     *             "at": "2026-12-11T09:41:35Z",
                     *             "final": true,
                     *             "success": true,
                     *             "offRamp": "0xd137d34390e73c961897a2d55962e8ef396947e9"
                     *           },
                     *           "attempts": 1,
                     *           "failedAttempts": 0,
                     *           "firstAttemptAt": "2026-12-11T09:41:35Z",
                     *           "lastAttemptAt": "2026-12-11T09:41:35Z",
                     *           "flags": [],
                     *           "assessment": {
                     *             "provenance": "inferred",
                     *             "rule": "execution-delay/v1",
                     *             "reason": "executed"
                     *           },
                     *           "orderingTime": "2026-12-11T09:41:35Z",
                     *           "updatedAt": "2026-12-11T09:54:40Z"
                     *         },
                     *         {
                     *           "messageId": "0xe4c122db8fb31270512cd4d2e89830b15461ec308a9e0359f6c49556c959cfaf",
                     *           "version": "2.0",
                     *           "state": "executed",
                     *           "stateProvenance": "observed",
                     *           "dataSource": "live",
                     *           "laneId": "5009297550715157269-4949039107694359620",
                     *           "source": {
                     *             "selector": "5009297550715157269",
                     *             "indexed": true,
                     *             "chainId": 1,
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum",
                     *             "dataSource": "live"
                     *           },
                     *           "dest": {
                     *             "selector": "4949039107694359620",
                     *             "indexed": true,
                     *             "chainId": 42161,
                     *             "name": "arbitrum-mainnet",
                     *             "displayName": "Arbitrum One",
                     *             "dataSource": "live"
                     *           },
                     *           "sequenceNumber": 4211,
                     *           "sender": "0xc8265d8b3a7545aefaec1dc1c44de5e4384f3bbf",
                     *           "receiver": "0x92cf178804c37a722503a023b5a6a642086f9c9f",
                     *           "sentAt": "2026-12-11T09:00:11Z",
                     *           "send": {
                     *             "chainSelector": "5009297550715157269",
                     *             "blockNumber": 21400100,
                     *             "blockHash": "0xc0c7ecd3ec561454fc9b015fdebcf83a5d9ede030c0c5b8e46f2e01b348a15f7",
                     *             "logIndex": 57,
                     *             "txHash": "0x4299c98323f01f5c92fbb7edcc801fb27f31126932329a696d32571ac3f20234",
                     *             "at": "2026-12-11T09:00:11Z",
                     *             "final": true
                     *           },
                     *           "sourceReady": {
                     *             "provenance": "inferred",
                     *             "rule": "source-ready/v1",
                     *             "ready": true,
                     *             "readyBy": "finalized",
                     *             "readyBlockNumber": 21400118,
                     *             "readyHeadTime": "2026-12-11T09:16:30Z",
                     *             "readyObservedAt": "2026-12-11T09:16:33Z",
                     *             "witnessed": true,
                     *             "inputs": {
                     *               "sendChainSelector": "5009297550715157269",
                     *               "sendBlockNumber": 21400100,
                     *               "requestedFinality": {
                     *                 "mode": "finalized",
                     *                 "depth": null,
                     *                 "raw": "0x00000000"
                     *               },
                     *               "finalityPolicy": {
                     *                 "mode": "tag",
                     *                 "safeTag": true,
                     *                 "source": "preset",
                     *                 "expectedFinalitySeconds": 960
                     *               }
                     *             }
                     *           },
                     *           "committedAt": null,
                     *           "commit": null,
                     *           "executedAt": "2026-12-11T09:19:02Z",
                     *           "execution": {
                     *             "chainSelector": "4949039107694359620",
                     *             "blockNumber": 301259325,
                     *             "blockHash": "0x1539a973564f4820333245b4363c7bebbb57e0b321674d8dc1dde9b6cb3c6baf",
                     *             "logIndex": 4,
                     *             "txHash": "0xa1a5fd4e72463e4bae1205eb4b718cf4990a72b67014ad9004e3f9a7cb3bc689",
                     *             "at": "2026-12-11T09:19:02Z",
                     *             "final": true,
                     *             "success": true,
                     *             "offRamp": "0xd9d685a033fe08872cdf396b001a547d3a7335e0"
                     *           },
                     *           "attempts": 1,
                     *           "failedAttempts": 0,
                     *           "firstAttemptAt": "2026-12-11T09:19:02Z",
                     *           "lastAttemptAt": "2026-12-11T09:19:02Z",
                     *           "flags": [
                     *             "reorged"
                     *           ],
                     *           "assessment": {
                     *             "provenance": "inferred",
                     *             "rule": "execution-delay/v1",
                     *             "reason": "executed"
                     *           },
                     *           "orderingTime": "2026-12-11T09:00:11Z",
                     *           "updatedAt": "2026-12-11T09:38:20Z"
                     *         }
                     *       ],
                     *       "nextCursor": null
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
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["MessageDetail"];
                };
            };
            400: components["responses"]["BadRequest"];
            404: components["responses"]["NotFound"];
            default: components["responses"]["Error"];
        };
    };
    listLanes: {
        parameters: {
            query?: {
                /** @description Length of the window, in seconds, that ends at the moment of the request. At most 30 days (ARCHITECTURE.md 28.4). */
                windowSeconds?: components["parameters"]["WindowSeconds"];
                /** @description Most items in one page. A page can be shorter than limit, or empty, and still have a nextCursor (ARCHITECTURE.md 28.1). */
                limit?: components["parameters"]["Limit"];
                /** @description The nextCursor of the previous page. It is opaque: it encodes the sort key of the last row the server examined, which need not be a row it returned, and a digest of the filters. A cursor used with other filters is 400 (ARCHITECTURE.md 28.1). */
                cursor?: components["parameters"]["Cursor"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description A page of lanes. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "items": [
                     *         {
                     *           "id": "124615329519749607-5009297550715157269",
                     *           "source": {
                     *             "selector": "124615329519749607",
                     *             "indexed": false,
                     *             "chainId": null,
                     *             "name": null,
                     *             "displayName": null,
                     *             "dataSource": null
                     *           },
                     *           "dest": {
                     *             "selector": "5009297550715157269",
                     *             "indexed": true,
                     *             "chainId": 1,
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum",
                     *             "dataSource": "live"
                     *           },
                     *           "dataSource": "live",
                     *           "versions": [
                     *             "1.6"
                     *           ],
                     *           "onRamps": [],
                     *           "offRamps": [
                     *             {
                     *               "address": "0xd137d34390e73c961897a2d55962e8ef396947e9",
                     *               "chainSelector": "5009297550715157269",
                     *               "typeAndVersion": "OffRamp 1.6.0",
                     *               "family": "1.6",
                     *               "supported": true,
                     *               "unsupportedReason": null,
                     *               "active": true,
                     *               "confirmed": true,
                     *               "status": null
                     *             }
                     *           ],
                     *           "counts": {
                     *             "windowSeconds": 86400,
                     *             "messages": 1,
                     *             "notExecuted": 0,
                     *             "failed": 0,
                     *             "delayed": {
                     *               "count": 0,
                     *               "lowerBound": false
                     *             },
                     *             "endToEnd": null
                     *           }
                     *         },
                     *         {
                     *           "id": "4949039107694359620-5009297550715157269",
                     *           "source": {
                     *             "selector": "4949039107694359620",
                     *             "indexed": true,
                     *             "chainId": 42161,
                     *             "name": "arbitrum-mainnet",
                     *             "displayName": "Arbitrum One",
                     *             "dataSource": "live"
                     *           },
                     *           "dest": {
                     *             "selector": "5009297550715157269",
                     *             "indexed": true,
                     *             "chainId": 1,
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum",
                     *             "dataSource": "live"
                     *           },
                     *           "dataSource": "live",
                     *           "versions": [
                     *             "2.0"
                     *           ],
                     *           "onRamps": [
                     *             {
                     *               "address": "0x673c48b940264db785a2b7205d6c8933533d724f",
                     *               "chainSelector": "4949039107694359620",
                     *               "typeAndVersion": "OnRamp 2.0.0",
                     *               "family": "2.0",
                     *               "supported": true,
                     *               "unsupportedReason": null,
                     *               "active": true,
                     *               "confirmed": true,
                     *               "status": {
                     *                 "provenance": "inferred",
                     *                 "rule": "lane-status/v1",
                     *                 "gates": {
                     *                   "enabled": true,
                     *                   "feeQuoterEnabled": true,
                     *                   "cursed": false,
                     *                   "globallyCursed": false,
                     *                   "routerCursed": false
                     *                 },
                     *                 "enabled": "enabled",
                     *                 "cursed": "not_cursed",
                     *                 "blockNumber": 301279980,
                     *                 "checkedAt": "2026-12-11T10:45:06Z",
                     *                 "unknownReason": null
                     *               }
                     *             }
                     *           ],
                     *           "offRamps": [
                     *             {
                     *               "address": "0x6fac13fabcf490da93b254d7ab477640754e4717",
                     *               "chainSelector": "5009297550715157269",
                     *               "typeAndVersion": "OffRamp 2.0.0",
                     *               "family": "2.0",
                     *               "supported": true,
                     *               "unsupportedReason": null,
                     *               "active": true,
                     *               "confirmed": true,
                     *               "status": {
                     *                 "provenance": "inferred",
                     *                 "rule": "lane-status/v1",
                     *                 "gates": {
                     *                   "enabled": true,
                     *                   "feeQuoterEnabled": null,
                     *                   "cursed": false,
                     *                   "globallyCursed": false,
                     *                   "routerCursed": false
                     *                 },
                     *                 "enabled": "enabled",
                     *                 "cursed": "not_cursed",
                     *                 "blockNumber": 21400620,
                     *                 "checkedAt": "2026-12-11T10:45:02Z",
                     *                 "unknownReason": null
                     *               }
                     *             }
                     *           ],
                     *           "counts": {
                     *             "windowSeconds": 86400,
                     *             "messages": 1,
                     *             "notExecuted": 0,
                     *             "failed": 0,
                     *             "delayed": {
                     *               "count": 0,
                     *               "lowerBound": false
                     *             },
                     *             "endToEnd": {
                     *               "p50": 2516,
                     *               "p95": 2516
                     *             }
                     *           }
                     *         },
                     *         {
                     *           "id": "5009297550715157269-124615329519749607",
                     *           "source": {
                     *             "selector": "5009297550715157269",
                     *             "indexed": true,
                     *             "chainId": 1,
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum",
                     *             "dataSource": "live"
                     *           },
                     *           "dest": {
                     *             "selector": "124615329519749607",
                     *             "indexed": false,
                     *             "chainId": null,
                     *             "name": null,
                     *             "displayName": null,
                     *             "dataSource": null
                     *           },
                     *           "dataSource": "live",
                     *           "versions": [
                     *             "1.6"
                     *           ],
                     *           "onRamps": [
                     *             {
                     *               "address": "0x928e3c464edecde47f081f6d45750e6b75202d17",
                     *               "chainSelector": "5009297550715157269",
                     *               "typeAndVersion": "OnRamp 1.6.0",
                     *               "family": "1.6",
                     *               "supported": true,
                     *               "unsupportedReason": null,
                     *               "active": true,
                     *               "confirmed": true,
                     *               "status": null
                     *             }
                     *           ],
                     *           "offRamps": [],
                     *           "counts": {
                     *             "windowSeconds": 86400,
                     *             "messages": 0,
                     *             "notExecuted": 0,
                     *             "failed": 0,
                     *             "delayed": {
                     *               "count": 0,
                     *               "lowerBound": true
                     *             },
                     *             "endToEnd": null
                     *           }
                     *         },
                     *         {
                     *           "id": "5009297550715157269-4949039107694359620",
                     *           "source": {
                     *             "selector": "5009297550715157269",
                     *             "indexed": true,
                     *             "chainId": 1,
                     *             "name": "ethereum-mainnet",
                     *             "displayName": "Ethereum",
                     *             "dataSource": "live"
                     *           },
                     *           "dest": {
                     *             "selector": "4949039107694359620",
                     *             "indexed": true,
                     *             "chainId": 42161,
                     *             "name": "arbitrum-mainnet",
                     *             "displayName": "Arbitrum One",
                     *             "dataSource": "live"
                     *           },
                     *           "dataSource": "live",
                     *           "versions": [
                     *             "2.0"
                     *           ],
                     *           "onRamps": [
                     *             {
                     *               "address": "0x53d4fdf8a4864de4b73e9e5e9a0a20db132ac1c8",
                     *               "chainSelector": "5009297550715157269",
                     *               "typeAndVersion": "OnRamp 2.0.0",
                     *               "family": "2.0",
                     *               "supported": true,
                     *               "unsupportedReason": null,
                     *               "active": true,
                     *               "confirmed": true,
                     *               "status": {
                     *                 "provenance": "inferred",
                     *                 "rule": "lane-status/v1",
                     *                 "gates": {
                     *                   "enabled": true,
                     *                   "feeQuoterEnabled": true,
                     *                   "cursed": false,
                     *                   "globallyCursed": false,
                     *                   "routerCursed": false
                     *                 },
                     *                 "enabled": "enabled",
                     *                 "cursed": "not_cursed",
                     *                 "blockNumber": 21400620,
                     *                 "checkedAt": "2026-12-11T10:45:02Z",
                     *                 "unknownReason": null
                     *               }
                     *             },
                     *             {
                     *               "address": "0x877dff2f0dde1f48982ef2ac1bb6db766d66bc71",
                     *               "chainSelector": "5009297550715157269",
                     *               "typeAndVersion": "EVM2EVMOnRamp 1.5.0",
                     *               "family": null,
                     *               "supported": false,
                     *               "unsupportedReason": "older_version",
                     *               "active": false,
                     *               "confirmed": true,
                     *               "status": null
                     *             }
                     *           ],
                     *           "offRamps": [
                     *             {
                     *               "address": "0xd9d685a033fe08872cdf396b001a547d3a7335e0",
                     *               "chainSelector": "4949039107694359620",
                     *               "typeAndVersion": "OffRamp 2.0.0",
                     *               "family": "2.0",
                     *               "supported": true,
                     *               "unsupportedReason": null,
                     *               "active": true,
                     *               "confirmed": true,
                     *               "status": {
                     *                 "provenance": "inferred",
                     *                 "rule": "lane-status/v1",
                     *                 "gates": {
                     *                   "enabled": true,
                     *                   "feeQuoterEnabled": null,
                     *                   "cursed": false,
                     *                   "globallyCursed": false,
                     *                   "routerCursed": null
                     *                 },
                     *                 "enabled": "enabled",
                     *                 "cursed": "unknown",
                     *                 "blockNumber": 301279980,
                     *                 "checkedAt": "2026-12-11T10:45:06Z",
                     *                 "unknownReason": "routerCursed: the contract the Router asks about a global curse is not known"
                     *               }
                     *             }
                     *           ],
                     *           "counts": {
                     *             "windowSeconds": 86400,
                     *             "messages": 2,
                     *             "notExecuted": 1,
                     *             "failed": 0,
                     *             "delayed": {
                     *               "count": 1,
                     *               "lowerBound": false
                     *             },
                     *             "endToEnd": {
                     *               "p50": 1131,
                     *               "p95": 1131
                     *             }
                     *           }
                     *         }
                     *       ],
                     *       "nextCursor": null
                     *     }
                     */
                    "application/json": components["schemas"]["LanePage"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    getStatsOverview: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The totals. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "dataMode": "live",
                     *       "messagesByState": {
                     *         "sent": 0,
                     *         "source_finalized": 1,
                     *         "committed": 0,
                     *         "failed": 0,
                     *         "executed": 3,
                     *         "orphaned": 0
                     *       },
                     *       "notExecuted": 1,
                     *       "delayed": {
                     *         "count": 1,
                     *         "lowerBound": true
                     *       },
                     *       "stalled": {
                     *         "count": 0,
                     *         "lowerBound": true
                     *       },
                     *       "openIncidents": {
                     *         "info": 0,
                     *         "warning": 1,
                     *         "critical": 0
                     *       },
                     *       "chains": {
                     *         "syncing": 0,
                     *         "live": 2,
                     *         "degraded": 0,
                     *         "halted": 0,
                     *         "unknown": 0
                     *       }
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
                /** @description Source of the lane. */
                sourceSelector?: components["schemas"]["ChainSelector"];
                /** @description Destination of the lane. */
                destSelector?: components["schemas"]["ChainSelector"];
                /** @description The latency to measure. */
                stage?: components["schemas"]["LatencyStage"];
                /** @description Length of the window, in seconds, that ends at the moment of the request. At most 30 days (ARCHITECTURE.md 28.4). */
                windowSeconds?: components["parameters"]["WindowSeconds"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description The distribution. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "dataMode": "live",
                     *       "stage": "end_to_end",
                     *       "provenance": "observed",
                     *       "rule": null,
                     *       "windowSeconds": 86400,
                     *       "sourceSelector": null,
                     *       "destSelector": null,
                     *       "count": 2,
                     *       "percentiles": {
                     *         "p50": 1131,
                     *         "p90": 2516,
                     *         "p95": 2516,
                     *         "p99": 2516
                     *       },
                     *       "unwitnessedExcluded": 0,
                     *       "histogram": [
                     *         {
                     *           "leSeconds": 5,
                     *           "count": 0
                     *         },
                     *         {
                     *           "leSeconds": 10,
                     *           "count": 0
                     *         },
                     *         {
                     *           "leSeconds": 30,
                     *           "count": 0
                     *         },
                     *         {
                     *           "leSeconds": 60,
                     *           "count": 0
                     *         },
                     *         {
                     *           "leSeconds": 120,
                     *           "count": 0
                     *         },
                     *         {
                     *           "leSeconds": 300,
                     *           "count": 0
                     *         },
                     *         {
                     *           "leSeconds": 600,
                     *           "count": 0
                     *         },
                     *         {
                     *           "leSeconds": 900,
                     *           "count": 0
                     *         },
                     *         {
                     *           "leSeconds": 1200,
                     *           "count": 1
                     *         },
                     *         {
                     *           "leSeconds": 1800,
                     *           "count": 1
                     *         },
                     *         {
                     *           "leSeconds": 3600,
                     *           "count": 2
                     *         },
                     *         {
                     *           "leSeconds": 7200,
                     *           "count": 2
                     *         },
                     *         {
                     *           "leSeconds": 14400,
                     *           "count": 2
                     *         },
                     *         {
                     *           "leSeconds": 43200,
                     *           "count": 2
                     *         },
                     *         {
                     *           "leSeconds": 86400,
                     *           "count": 2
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
            /** @description Rules and channels. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example {
                     *       "rules": [
                     *         {
                     *           "kind": "messages_delayed",
                     *           "enabled": true,
                     *           "thresholds": [
                     *             {
                     *               "name": "delayedAfter",
                     *               "seconds": 900,
                     *               "laneId": null,
                     *               "chainSelector": null
                     *             },
                     *             {
                     *               "name": "stalledAfter",
                     *               "seconds": 7200,
                     *               "laneId": null,
                     *               "chainSelector": null
                     *             },
                     *             {
                     *               "name": "delayedAfter",
                     *               "seconds": 1500,
                     *               "laneId": "5009297550715157269-4949039107694359620",
                     *               "chainSelector": null
                     *             },
                     *             {
                     *               "name": "delayedLookback",
                     *               "seconds": 604800,
                     *               "laneId": null,
                     *               "chainSelector": null
                     *             }
                     *           ]
                     *         },
                     *         {
                     *           "kind": "executions_failed",
                     *           "enabled": true,
                     *           "thresholds": [
                     *             {
                     *               "name": "failedAfter",
                     *               "seconds": 600,
                     *               "laneId": null,
                     *               "chainSelector": null
                     *             },
                     *             {
                     *               "name": "failedLookback",
                     *               "seconds": 86400,
                     *               "laneId": null,
                     *               "chainSelector": null
                     *             }
                     *           ]
                     *         },
                     *         {
                     *           "kind": "commit_unexecuted",
                     *           "enabled": true,
                     *           "thresholds": [
                     *             {
                     *               "name": "commitExecutionBudget",
                     *               "seconds": 3600,
                     *               "laneId": null,
                     *               "chainSelector": null
                     *             },
                     *             {
                     *               "name": "commitLookback",
                     *               "seconds": 604800,
                     *               "laneId": null,
                     *               "chainSelector": null
                     *             }
                     *           ]
                     *         },
                     *         {
                     *           "kind": "finality_stalled",
                     *           "enabled": true,
                     *           "thresholds": [
                     *             {
                     *               "name": "finalityStallAfter",
                     *               "seconds": 2880,
                     *               "laneId": null,
                     *               "chainSelector": "5009297550715157269"
                     *             },
                     *             {
                     *               "name": "finalityStallAfter",
                     *               "seconds": 3420,
                     *               "laneId": null,
                     *               "chainSelector": "4949039107694359620"
                     *             }
                     *           ]
                     *         },
                     *         {
                     *           "kind": "head_stalled",
                     *           "enabled": true,
                     *           "thresholds": [
                     *             {
                     *               "name": "headStallAfter",
                     *               "seconds": 180,
                     *               "laneId": null,
                     *               "chainSelector": "5009297550715157269"
                     *             },
                     *             {
                     *               "name": "headStallAfter",
                     *               "seconds": 0,
                     *               "laneId": null,
                     *               "chainSelector": "4949039107694359620"
                     *             }
                     *           ]
                     *         },
                     *         {
                     *           "kind": "lane_cursed",
                     *           "enabled": true,
                     *           "thresholds": []
                     *         },
                     *         {
                     *           "kind": "lane_disabled",
                     *           "enabled": false,
                     *           "thresholds": []
                     *         }
                     *       ],
                     *       "channels": [
                     *         {
                     *           "name": "log",
                     *           "type": "log",
                     *           "minSeverity": "info",
                     *           "kinds": [
                     *             "all_providers_down",
                     *             "chain_halted",
                     *             "reorg_beyond_finality",
                     *             "reconciliation_mismatch",
                     *             "unsupported_contract",
                     *             "decode_failures",
                     *             "messages_delayed",
                     *             "executions_failed",
                     *             "commit_unexecuted",
                     *             "finality_stalled",
                     *             "head_stalled",
                     *             "lane_cursed",
                     *             "lane_disabled"
                     *           ],
                     *           "dataSources": [
                     *             "live",
                     *             "simulated"
                     *           ]
                     *         },
                     *         {
                     *           "name": "ops",
                     *           "type": "webhook",
                     *           "minSeverity": "warning",
                     *           "kinds": [
                     *             "all_providers_down",
                     *             "chain_halted",
                     *             "reorg_beyond_finality",
                     *             "reconciliation_mismatch",
                     *             "unsupported_contract",
                     *             "decode_failures",
                     *             "messages_delayed",
                     *             "executions_failed",
                     *             "commit_unexecuted",
                     *             "finality_stalled",
                     *             "head_stalled",
                     *             "lane_cursed",
                     *             "lane_disabled"
                     *           ],
                     *           "dataSources": [
                     *             "live"
                     *           ]
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["AlertRuleList"];
                };
            };
            400: components["responses"]["BadRequest"];
            default: components["responses"]["Error"];
        };
    };
    streamEvents: {
        parameters: {
            query?: {
                /** @description Comma-separated topics to receive; all when absent. resync is sent whatever the topics. */
                topics?: components["schemas"]["StreamTopic"][];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description An open text/event-stream. */
            200: {
                headers: {
                    "X-Request-Id": components["headers"]["XRequestId"];
                    "Cache-Control": components["headers"]["CacheControl"];
                    [name: string]: unknown;
                };
                content: {
                    /**
                     * @example event: resync
                     *     data: {}
                     *
                     *     event: message.updated
                     *     data: {"messageId":"0x3e1acbdaf2b0f132dfc4671e7ece9a444d8a39f108c8e27c368b4c9235a50e0b","laneId":"5009297550715157269-4949039107694359620"}
                     *
                     *     event: incident.updated
                     *     data: {"incidentId":"5"}
                     *
                     *     : heartbeat
                     */
                    "text/event-stream": string;
                };
            };
            400: components["responses"]["BadRequest"];
            503: components["responses"]["StreamUnavailable"];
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
                    "Cache-Control": components["headers"]["CacheControl"];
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
                    "Cache-Control": components["headers"]["CacheControl"];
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
                     *           "name": "schema",
                     *           "ok": true,
                     *           "detail": "version 2"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["Readiness"];
                };
            };
            /** @description The service is not ready: the same object, saying what is not ready. */
            503: {
                headers: {
                    "Cache-Control": components["headers"]["CacheControl"];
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
                     *           "ok": true
                     *         },
                     *         {
                     *           "name": "schema",
                     *           "ok": false,
                     *           "detail": "the database schema is at version 1; this binary expects version 2"
                     *         }
                     *       ]
                     *     }
                     */
                    "application/json": components["schemas"]["Readiness"];
                };
            };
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
                     * @example # HELP sentinel_messages_executed_before_ready_total Executions stored before their send was ready.
                     *     # TYPE sentinel_messages_executed_before_ready_total counter
                     *     sentinel_messages_executed_before_ready_total{chain="arbitrum-mainnet"} 0
                     */
                    "text/plain": string;
                };
            };
            default: components["responses"]["Error"];
        };
    };
}
