import type {
  AlertRule,
  Chain,
  ChainRef,
  DataSource,
  EventRef,
  Incident,
  IncidentKind,
  Lane,
  MessageDetail,
  MessageFlag,
  MessageState,
  MessageSummary,
  Provider,
  ReconciliationRun,
  Reorg,
  Severity,
  SyncStream,
  TimelineEntry,
} from "../api/types";
import { itemAt, createRng, type Rng } from "./rng";

/**
 * Deterministic fixture data for the mock API. The same seed and clock always
 * produce the same data. All values are synthetic.
 */
export interface FixtureOptions {
  seed?: number;
  /** Epoch milliseconds the data is generated relative to. */
  now?: number;
  /** Force every entity to one data source (used to test labelling). */
  dataSource?: DataSource;
  messageCount?: number;
}

interface MessageTiming {
  finalitySec: number;
  commitSec: number;
  execSec: number;
  sourceBlock: number;
  commitBlock: number | undefined;
  execBlock: number | undefined;
  commitTxHash: string | undefined;
  failureReason: string | undefined;
}

export interface MockMessage {
  summary: MessageSummary;
  timing: MessageTiming;
  feeToken: string;
  feeAmount: string;
  dataLength: number;
  tokenTransfers: { token: string; amount: string }[];
}

export interface Fixtures {
  now: number;
  startedAt: number;
  chains: Chain[];
  providers: Provider[];
  sync: SyncStream[];
  reorgs: Reorg[];
  reconciliations: ReconciliationRun[];
  lanes: Lane[];
  messages: MockMessage[];
  incidents: Incident[];
  alertRules: AlertRule[];
}

export const DEFAULT_SEED = 20260115;
export const DEFAULT_NOW = Date.UTC(2026, 0, 15, 12, 0, 0);

export function iso(ms: number): string {
  return new Date(Math.floor(ms / 1000) * 1000).toISOString().replace(".000Z", "Z");
}

interface ChainSeed {
  chainId: number;
  selector: string;
  name: string;
  displayName: string;
  networkType: Chain["networkType"];
  dataSource: DataSource;
  blockTimeSec: number;
  head: number;
  finalityLagBlocks: number;
  finality: Chain["finality"];
  finalitySec: number;
  status: Chain["status"];
  statusReason?: string;
}

const CHAIN_SEEDS: ChainSeed[] = [
  {
    chainId: 1,
    selector: "5009297550715157269",
    name: "ethereum-mainnet",
    displayName: "Ethereum Mainnet",
    networkType: "mainnet",
    dataSource: "live",
    blockTimeSec: 12,
    head: 21_400_000,
    finalityLagBlocks: 64,
    finality: { mode: "tag", safeTag: true, source: "Finalized block tag reported by the node (proof-of-stake checkpoints)" },
    finalitySec: 900,
    status: "live",
  },
  {
    chainId: 42161,
    selector: "4949039107694359620",
    name: "arbitrum-mainnet",
    displayName: "Arbitrum One",
    networkType: "mainnet",
    dataSource: "live",
    blockTimeSec: 0.25,
    head: 301_250_000,
    finalityLagBlocks: 4_000,
    finality: { mode: "tag", safeTag: true, source: "Finalized block tag; follows the parent chain's finality of batch postings" },
    finalitySec: 1_080,
    status: "live",
  },
  {
    chainId: 8453,
    selector: "15971525489660198786",
    name: "base-mainnet",
    displayName: "Base",
    networkType: "mainnet",
    dataSource: "live",
    blockTimeSec: 2,
    head: 24_800_000,
    finalityLagBlocks: 500,
    finality: { mode: "tag", tagOffset: 10, safeTag: true, source: "Finalized block tag with a 10-block safety margin (node configuration)" },
    finalitySec: 1_020,
    status: "live",
  },
  {
    chainId: 137,
    selector: "4051577828743386545",
    name: "polygon-mainnet",
    displayName: "Polygon PoS",
    networkType: "mainnet",
    dataSource: "live",
    blockTimeSec: 2,
    head: 66_900_000,
    finalityLagBlocks: 128,
    finality: { mode: "depth", depth: 128, safeTag: false, source: "Fixed confirmation depth from node configuration" },
    finalitySec: 260,
    status: "degraded",
    statusReason: "Two of three providers are rate limited or have an open circuit.",
  },
  {
    chainId: 31337,
    selector: "9000000000000000001",
    name: "local-dev-a",
    displayName: "Local dev chain A",
    networkType: "local",
    dataSource: "simulated",
    blockTimeSec: 1,
    head: 48_200,
    finalityLagBlocks: 2,
    finality: { mode: "depth", depth: 2, safeTag: false, source: "Local development chain configuration" },
    finalitySec: 2,
    status: "live",
  },
  {
    chainId: 31338,
    selector: "9000000000000000002",
    name: "local-dev-b",
    displayName: "Local dev chain B",
    networkType: "local",
    dataSource: "simulated",
    blockTimeSec: 1,
    head: 47_950,
    finalityLagBlocks: 2,
    finality: { mode: "depth", depth: 2, safeTag: false, source: "Local development chain configuration" },
    finalitySec: 2,
    status: "syncing",
    statusReason: "Backfill of historical blocks is in progress.",
  },
];

const LANE_PAIRS: [number, number][] = [
  [0, 1],
  [1, 0],
  [0, 2],
  [2, 0],
  [0, 3],
  [3, 0],
  [1, 2],
  [2, 3],
  [4, 5],
  [5, 4],
];

function blockAt(seed: ChainSeed, now: number, ms: number): number {
  return Math.max(1, seed.head - Math.round((now - ms) / 1000 / seed.blockTimeSec));
}

function chainRef(chain: Chain): ChainRef {
  return {
    selector: chain.selector,
    name: chain.name,
    displayName: chain.displayName,
    chainId: chain.chainId,
    dataSource: chain.dataSource,
    indexed: true,
  };
}

function buildChains(rng: Rng, now: number, force?: DataSource): Chain[] {
  return CHAIN_SEEDS.map((s, i) => {
    const lagBlocks = s.status === "syncing" ? 1_840 : s.status === "degraded" ? rng.int(40, 90) : rng.int(0, 3);
    const lagSeconds = Math.round(lagBlocks * s.blockTimeSec * 10) / 10 + (lagBlocks === 0 ? 1.2 : 0);
    const headAt = now - rng.int(0, 4) * 1000;
    const finalizedNumber = s.head - s.finalityLagBlocks;
    const finalizedAt = headAt - s.finalityLagBlocks * s.blockTimeSec * 1000;
    const chain: Chain = {
      chainId: s.chainId,
      selector: s.selector,
      name: s.name,
      displayName: s.displayName,
      family: "evm",
      networkType: s.networkType,
      dataSource: force ?? s.dataSource,
      enabled: true,
      finality: s.finality,
      status: s.status,
      head: { number: s.head, hash: rng.hex(32), timestamp: iso(headAt), observedAt: iso(headAt + 400) },
      finalized: {
        number: finalizedNumber,
        hash: rng.hex(32),
        timestamp: iso(finalizedAt),
        observedAt: iso(finalizedAt + 1_500),
      },
      verifiedThrough: finalizedNumber - rng.int(20, 400),
      ingest: { nextBlock: s.head - lagBlocks + 1, lagBlocks, lagSeconds },
      providersHealthy: i === 3 ? 1 : 2,
      providersTotal: i === 3 ? 3 : 2,
      updatedAt: iso(now - rng.int(0, 5) * 1000),
    };
    if (s.statusReason) chain.statusReason = s.statusReason;
    if (s.finality.safeTag) chain.safe = { number: s.head - Math.ceil(s.finalityLagBlocks / 2), hash: rng.hex(32) };
    if (i === 0 || i === 3) chain.lastReorgAt = iso(now - rng.int(10, 300) * 60_000);
    if (s.status === "syncing") delete chain.verifiedThrough;
    return chain;
  });
}

function buildProviders(rng: Rng, now: number, chains: Chain[]): Provider[] {
  const out: Provider[] = [];
  chains.forEach((c, i) => {
    const local = c.networkType === "local";
    const names = local ? ["anvil", "anvil-replica"] : i === 3 ? ["primary-rpc", "secondary-rpc", "public-rpc"] : ["primary-rpc", "secondary-rpc"];
    names.forEach((name, j) => {
      const host = local ? `http://127.0.0.1:${8545 + i * 10 + j}` : `https://${name}.${c.name}.rpc.invalid`;
      let state: Provider["state"] = "healthy";
      let circuit: Provider["circuit"] = "closed";
      if (i === 3 && j === 1) {
        state = "rate_limited";
        circuit = "half_open";
      }
      if (i === 3 && j === 2) {
        state = "circuit_open";
        circuit = "open";
      }
      if (i === 1 && j === 1) state = "degraded";
      const failing = state !== "healthy";
      const p: Provider = {
        chainSelector: c.selector,
        chainId: c.chainId,
        dataSource: c.dataSource,
        name,
        host,
        state,
        circuit,
        latencyMs: { p50: local ? rng.int(1, 4) : rng.int(45, 140) * (failing ? 3 : 1), p95: local ? rng.int(5, 12) : rng.int(180, 420) * (failing ? 3 : 1) },
        successRate: failing ? Math.round((0.6 + rng.next() * 0.3) * 1000) / 1000 : Math.round((0.995 + rng.next() * 0.005) * 1000) / 1000,
        requestsPerMinute: local ? rng.int(20, 60) : rng.int(80, 260),
        rateLimitedCount: state === "rate_limited" ? rng.int(30, 90) : 0,
        consecutiveFailures: state === "circuit_open" ? rng.int(8, 20) : state === "rate_limited" ? rng.int(1, 4) : 0,
        headNumber: c.head ? c.head.number - (failing ? rng.int(3, 40) : 0) : undefined,
        headLagBlocks: failing ? rng.int(3, 40) : 0,
        supportsFinalizedTag: c.finality.mode === "tag",
        lastSuccessAt: iso(now - (state === "circuit_open" ? rng.int(5, 20) * 60_000 : rng.int(0, 5) * 1000)),
        windowSeconds: 300,
        updatedAt: iso(now - rng.int(0, 10) * 1000),
      };
      if (p.headNumber === undefined) delete p.headNumber;
      if (failing || rng.chance(0.3)) {
        const kind: NonNullable<Provider["lastError"]>["kind"] =
          state === "rate_limited" ? "rate_limited" : state === "circuit_open" ? "transient" : rng.pick(["transient", "range_too_large", "inconsistent"] as const);
        const message =
          kind === "rate_limited"
            ? "429 Too Many Requests"
            : kind === "range_too_large"
              ? "eth_getLogs block range exceeds the provider limit of 2000 blocks"
              : kind === "inconsistent"
                ? "eth_getLogs returned logs for a block hash the provider does not report as canonical"
                : state === "circuit_open"
                  ? "dial tcp: i/o timeout"
                  : "connection reset by peer";
        p.lastError = { kind, message, at: iso(now - rng.int(10, 900) * 1000) };
      }
      out.push(p);
    });
  });
  return out;
}

function buildSync(rng: Rng, now: number, chains: Chain[]): SyncStream[] {
  const out: SyncStream[] = [];
  chains.forEach((c, i) => {
    const head = c.head?.number ?? 0;
    out.push({
      chainSelector: c.selector,
      chainId: c.chainId,
      dataSource: c.dataSource,
      stream: "live",
      kind: "live",
      fromBlock: head - rng.int(20_000, 80_000),
      toBlock: null,
      nextBlock: c.ingest.nextBlock,
      status: c.status === "halted" ? "halted" : "active",
      percent: null,
      blocksPerSecond: Math.round((1 / itemAt(CHAIN_SEEDS, i).blockTimeSec) * 100) / 100,
      etaSeconds: null,
      updatedAt: iso(now - rng.int(0, 5) * 1000),
    });
    if (i % 2 === 1 || c.status === "syncing") {
      const from = Math.max(1, head - rng.int(200_000, 900_000));
      const to = head - rng.int(80_000, 120_000);
      const complete = i === 1;
      const halted = i === 3;
      const pct = complete ? 100 : halted ? 41.7 : Math.round(rng.next() * 900) / 10;
      const next = Math.round(from + ((to - from) * pct) / 100);
      const bps = complete || halted ? null : rng.int(120, 900);
      out.push({
        chainSelector: c.selector,
        chainId: c.chainId,
        dataSource: c.dataSource,
        stream: `backfill-${from}`,
        kind: "backfill",
        fromBlock: from,
        toBlock: to,
        nextBlock: complete ? to + 1 : next,
        status: complete ? "complete" : halted ? "halted" : "active",
        percent: pct,
        blocksPerSecond: bps,
        etaSeconds: bps ? Math.round((to - next) / bps) : null,
        updatedAt: iso(now - rng.int(0, 120) * 1000),
      });
    }
  });
  return out;
}

function buildReorgs(rng: Rng, now: number, chains: Chain[]): Reorg[] {
  const out: Reorg[] = [];
  for (let n = 0; n < 14; n++) {
    const ci = rng.pick([0, 0, 1, 2, 3, 3, 3, 4]);
    const c = itemAt(chains, ci);
    const seed = itemAt(CHAIN_SEEDS, ci);
    const at = now - rng.int(5, 72 * 60) * 60_000;
    const beyond = n === 3;
    const depth = beyond ? seed.finalityLagBlocks + 6 : rng.int(1, ci === 3 ? 12 : 3);
    const oldTipNum = blockAt(seed, now, at);
    const reorg: Reorg = {
      id: `reorg-${String(n + 1).padStart(4, "0")}`,
      chainSelector: c.selector,
      chainId: c.chainId,
      dataSource: c.dataSource,
      detectedAt: iso(at),
      depth,
      oldTip: { number: oldTipNum, hash: rng.hex(32) },
      newHead: { number: oldTipNum + rng.int(0, 2), hash: rng.hex(32) },
      blocksOrphaned: beyond ? depth : rng.int(1, depth),
      logsOrphaned: rng.int(0, depth * 4),
      beyondFinality: beyond,
    };
    if (!beyond) reorg.ancestor = { number: oldTipNum - depth, hash: rng.hex(32) };
    out.push(reorg);
  }
  return out.sort((a, b) => b.detectedAt.localeCompare(a.detectedAt));
}

function buildReconciliations(rng: Rng, now: number, chains: Chain[]): ReconciliationRun[] {
  const out: ReconciliationRun[] = [];
  for (let n = 0; n < 60; n++) {
    const c = rng.pick(chains);
    const to = (c.finalized?.number ?? 1000) - n * 1000;
    const stored = rng.int(40, 400);
    // One run that could not be confirmed and one that was repaired; the rest match.
    const outcome: ReconciliationRun["outcome"] = n === 7 ? "inconclusive" : n === 23 ? "repaired" : "match";
    const missing = outcome === "match" ? 0 : rng.int(1, 3);
    out.push({
      id: `recon-${String(n + 1).padStart(4, "0")}`,
      chainSelector: c.selector,
      chainId: c.chainId,
      dataSource: c.dataSource,
      fromBlock: to - 999,
      toBlock: to,
      checkedAt: iso(now - n * rng.int(4, 9) * 60_000),
      logsStored: stored,
      logsRefetched: stored + missing,
      missing,
      extra: 0,
      outcome,
    });
  }
  return out.sort((a, b) => b.checkedAt.localeCompare(a.checkedAt));
}

const STATE_WEIGHTS: [MessageState, number][] = [
  ["executed", 0.58],
  ["committed", 0.13],
  ["source_finalized", 0.1],
  ["sent", 0.12],
  ["failed", 0.07],
];

function pickState(rng: Rng): MessageState {
  let r = rng.next();
  for (const [s, w] of STATE_WEIGHTS) {
    if (r < w) return s;
    r -= w;
  }
  return "executed";
}

function buildMessages(rng: Rng, now: number, chains: Chain[], lanes: Lane[], count: number): MockMessage[] {
  const out: MockMessage[] = [];
  const seqByLane = new Map<string, number>();
  for (let n = 0; n < count; n++) {
    const lane = itemAt(lanes, n % lanes.length);
    const si = chains.findIndex((c) => c.selector === lane.source.selector);
    const di = chains.findIndex((c) => c.selector === lane.dest.selector);
    const src = itemAt(CHAIN_SEEDS, si);
    const dst = itemAt(CHAIN_SEEDS, di);
    // Guarantee every state appears at least once, then follow the weights.
    const state = n < STATE_WEIGHTS.length ? itemAt(STATE_WEIGHTS, n)[0] : pickState(rng);
    const finalitySec = Math.round(src.finalitySec * (0.85 + rng.next() * 0.4));
    const commitSec = rng.int(40, 600);
    const execSec = rng.int(8, 240);
    const total = finalitySec + commitSec + execSec;
    let ageSec: number;
    const flags: MessageFlag[] = [];
    switch (state) {
      case "sent":
        ageSec = rng.int(5, Math.max(6, finalitySec - 5));
        if (rng.chance(0.1)) flags.push("reorged");
        break;
      case "source_finalized":
        ageSec = finalitySec + rng.int(5, commitSec);
        if (ageSec > finalitySec + 1_200) flags.push("delayed");
        break;
      case "committed": {
        const stalled = rng.chance(0.25);
        ageSec = stalled ? total + rng.int(3_600, 20_000) : finalitySec + commitSec + rng.int(1, execSec);
        if (stalled) flags.push("stalled", "manual_execution_eligible");
        else if (rng.chance(0.2)) flags.push("delayed");
        break;
      }
      case "failed":
        ageSec = total + rng.int(60, 80_000);
        flags.push("manual_execution_eligible");
        break;
      default:
        ageSec = total + rng.int(0, 86_000);
        if (rng.chance(0.06)) flags.push("delayed");
    }
    const sentAtMs = now - ageSec * 1000;
    const seq = (seqByLane.get(lane.id) ?? 1_000) + 1;
    seqByLane.set(lane.id, seq);
    const executed = state === "executed";
    const committedOrLater = state === "committed" || executed || state === "failed";
    const sourceTxHash = rng.hex(32);
    const destTxHash = executed || state === "failed" ? rng.hex(32) : undefined;
    const commitAtMs = sentAtMs + (finalitySec + commitSec) * 1000;
    const execAtMs = commitAtMs + execSec * 1000;
    const summary: MessageSummary = {
      messageId: rng.hex(32),
      source: lane.source,
      dest: lane.dest,
      laneId: lane.id,
      dataSource: lane.dataSource,
      sequenceNumber: seq,
      state,
      stateProvenance: state === "source_finalized" ? "inferred" : "observed",
      flags,
      sender: rng.hex(20),
      receiver: rng.hex(20),
      sentAt: iso(sentAtMs),
      sourceTxHash,
      tokenTransferCount: rng.chance(0.45) ? rng.int(1, 2) : 0,
      ageSeconds: ageSec,
      updatedAt: iso(executed ? execAtMs : committedOrLater ? commitAtMs : sentAtMs + Math.min(ageSec, finalitySec) * 1000),
    };
    if (destTxHash) summary.destTxHash = destTxHash;
    if (executed) summary.endToEndSeconds = total;
    const transfers = Array.from({ length: summary.tokenTransferCount }, () => ({
      token: rng.hex(20),
      amount: String(rng.int(1, 5_000) * 10 ** rng.int(0, 6)),
    }));
    out.push({
      summary,
      timing: {
        finalitySec,
        commitSec,
        execSec,
        sourceBlock: blockAt(src, now, sentAtMs),
        commitBlock: committedOrLater ? blockAt(dst, now, commitAtMs) : undefined,
        execBlock: destTxHash ? blockAt(dst, now, execAtMs) : undefined,
        commitTxHash: committedOrLater ? rng.hex(32) : undefined,
        failureReason: state === "failed" ? "Receiver reverted: execution ran out of gas" : undefined,
      },
      feeToken: rng.hex(20),
      feeAmount: String(rng.int(100, 9_000) * 10 ** 11),
      dataLength: rng.pick([0, 32, 64, 96, 128, 256]),
      tokenTransfers: transfers,
    });
  }
  return out.sort((a, b) => b.summary.sentAt.localeCompare(a.summary.sentAt) || a.summary.messageId.localeCompare(b.summary.messageId));
}

function buildLanes(rng: Rng, chains: Chain[]): Lane[] {
  return LANE_PAIRS.map(([s, d]) => {
    const src = itemAt(chains, s);
    const dst = itemAt(chains, d);
    const ds: DataSource = src.dataSource === "simulated" || dst.dataSource === "simulated" ? "simulated" : "live";
    return {
      id: `${src.selector}-${dst.selector}`,
      source: chainRef(src),
      dest: chainRef(dst),
      dataSource: ds,
      enabled: true,
      onRamp: { address: rng.hex(20), typeAndVersion: "OnRamp 1.6.0" },
      offRamp: { address: rng.hex(20), typeAndVersion: "OffRamp 1.6.0" },
      stats: { windowSeconds: 86_400, messages: 0, pending: 0, failed: 0 },
    };
  });
}

function fillLaneStats(lanes: Lane[], messages: MockMessage[]): void {
  for (const lane of lanes) {
    const ms = messages.filter((m) => m.summary.laneId === lane.id && m.summary.ageSeconds <= 86_400);
    const durations = ms.flatMap((m) => (m.summary.endToEndSeconds !== undefined ? [m.summary.endToEndSeconds] : [])).sort((a, b) => a - b);
    lane.stats = {
      windowSeconds: 86_400,
      messages: ms.length,
      pending: ms.filter((m) => m.summary.state !== "executed" && m.summary.state !== "failed").length,
      failed: ms.filter((m) => m.summary.state === "failed").length,
    };
    if (durations.length) {
      lane.stats.p50Seconds = percentile(durations, 0.5);
      lane.stats.p95Seconds = percentile(durations, 0.95);
    }
  }
}

export function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil(p * sorted.length) - 1));
  return itemAt(sorted, idx);
}

const INCIDENT_TEMPLATES: { kind: IncidentKind; severity: Severity; title: (x: string) => string; summary: string }[] = [
  { kind: "ingest_lag", severity: "warning", title: (c) => `${c} ingest is lagging`, summary: "Indexing is more than 50 blocks behind the chain head." },
  { kind: "provider_outage", severity: "warning", title: (c) => `RPC provider down on ${c}`, summary: "A provider's circuit breaker is open after repeated failures." },
  { kind: "deep_reorg", severity: "warning", title: (c) => `Deep reorg on ${c}`, summary: "A reorganisation replaced more blocks than the alert threshold." },
  { kind: "reorg_beyond_finality", severity: "critical", title: (c) => `Reorg beyond finality on ${c}`, summary: "A block recorded as final was replaced. Ingestion of the chain halted until an operator intervenes." },
  { kind: "reconciliation_mismatch", severity: "warning", title: (c) => `Reconciliation mismatch on ${c}`, summary: "A re-fetch of a finalized range found logs that were not stored." },
  { kind: "lane_stalled", severity: "critical", title: (l) => `Lane ${l} is stalled`, summary: "No message on this lane has executed for longer than the threshold while messages are pending." },
  { kind: "message_failed", severity: "warning", title: () => "Message execution failed", summary: "Execution on the destination chain reverted. The message is eligible for manual execution." },
  { kind: "message_stalled", severity: "warning", title: () => "Message stalled after commit", summary: "The message was committed but has not executed within the expected time." },
  { kind: "message_delayed", severity: "info", title: () => "Message delayed", summary: "The message is taking longer than the lane's usual latency." },
  { kind: "chain_halted", severity: "critical", title: (c) => `${c} indexing halted`, summary: "Indexing stopped making progress." },
  { kind: "head_stalled", severity: "warning", title: (c) => `${c} head has stopped advancing`, summary: "No provider has reported a new block for longer than the chain's expected block interval allows." },
  { kind: "all_providers_down", severity: "critical", title: (c) => `All RPC providers down on ${c}`, summary: "No configured provider answered successfully within the window." },
];

function buildIncidents(rng: Rng, now: number, chains: Chain[], lanes: Lane[], messages: MockMessage[], reorgs: Reorg[]): Incident[] {
  const out: Incident[] = [];
  const failed = messages.filter((m) => m.summary.state === "failed");
  const stalled = messages.filter((m) => m.summary.flags.includes("stalled"));
  const delayed = messages.filter((m) => m.summary.flags.includes("delayed"));
  for (let n = 0; n < 22; n++) {
    const t = itemAt(INCIDENT_TEMPLATES, n % INCIDENT_TEMPLATES.length);
    const open = n < 7 || n === 12;
    const openedMs = now - (open ? rng.int(2, 240) : rng.int(300, 4_000)) * 60_000;
    const base = {
      id: `inc-${String(n + 1).padStart(4, "0")}`,
      kind: t.kind,
      severity: t.severity,
      status: open ? ("open" as const) : ("resolved" as const),
      openedAt: iso(openedMs),
      updatedAt: iso(openedMs + rng.int(1, 30) * 60_000),
    };
    let inc: Incident;
    if (t.kind === "lane_stalled") {
      const lane = rng.pick(lanes);
      inc = {
        ...base,
        title: t.title(`${lane.source.displayName} to ${lane.dest.displayName}`),
        summary: t.summary,
        provenance: "inferred",
        dataSource: lane.dataSource,
        laneId: lane.id,
        evidence: [
          { label: "Pending messages", value: String(rng.int(3, 20)) },
          { label: "Oldest pending age", value: `${rng.int(2, 9)}h ${rng.int(0, 59)}m` },
          { label: "Lane", value: lane.id, href: `/api/v1/messages?sourceSelector=${lane.source.selector}&destSelector=${lane.dest.selector}` },
        ],
      };
    } else if (t.kind.startsWith("message_")) {
      const pool = t.kind === "message_failed" ? failed : t.kind === "message_stalled" ? stalled : delayed;
      const m = (pool.length ? rng.pick(pool) : rng.pick(messages)).summary;
      inc = {
        ...base,
        title: t.title(""),
        summary: t.summary,
        provenance: t.kind === "message_failed" ? "observed" : "inferred",
        dataSource: m.dataSource,
        chainSelector: m.dest.selector,
        laneId: m.laneId,
        messageId: m.messageId,
        evidence: [
          { label: "Message", value: m.messageId, href: `/api/v1/messages/${m.messageId}` },
          { label: "Sent", value: m.sentAt },
          { label: "State", value: m.state },
        ],
      };
    } else {
      const ci = t.kind === "reorg_beyond_finality" ? chains.findIndex((c) => c.selector === reorgs.find((r) => r.beyondFinality)?.chainSelector) : rng.pick([0, 1, 2, 3, 3, 4]);
      const c = itemAt(chains, Math.max(0, ci));
      inc = {
        ...base,
        title: t.title(c.displayName),
        summary: t.summary,
        provenance: t.kind === "ingest_lag" || t.kind === "reconciliation_mismatch" || t.kind.includes("reorg") ? "observed" : "inferred",
        dataSource: c.dataSource,
        chainSelector: c.selector,
        evidence: [
          { label: "Last block seen", value: String(c.head?.number ?? 0), href: `/api/v1/chains/${c.selector}` },
          { label: "Seconds since last block", value: String(rng.int(5, 600)) },
        ],
      };
    }
    if (!open) inc.resolvedAt = iso(openedMs + rng.int(31, 300) * 60_000);
    out.push(inc);
  }
  return out.sort((a, b) => b.openedAt.localeCompare(a.openedAt));
}

function buildAlertRules(): AlertRule[] {
  return [
    { id: "rule-message-delayed", kind: "message_delayed", description: "Alert when a message takes longer than the threshold to execute.", severity: "warning", enabled: true, thresholdSeconds: 3_600, channels: ["ops-chat"] },
    { id: "rule-message-failed", kind: "message_failed", description: "Alert when message execution fails on the destination chain.", severity: "warning", enabled: true, thresholdSeconds: null, channels: ["ops-chat", "pager"] },
    { id: "rule-lane-stalled", kind: "lane_stalled", description: "Alert when a lane has pending messages and no execution for the threshold.", severity: "critical", enabled: true, thresholdSeconds: 7_200, channels: ["pager"] },
    { id: "rule-ingest-lag", kind: "ingest_lag", description: "Alert when indexing falls behind the chain head.", severity: "warning", enabled: true, thresholdSeconds: 300, channels: ["ops-chat"] },
    { id: "rule-reorg-beyond-finality", kind: "reorg_beyond_finality", description: "Alert when a block recorded as final is replaced.", severity: "critical", enabled: true, thresholdSeconds: null, channels: ["pager"] },
  ];
}

export function generateFixtures(options: FixtureOptions = {}): Fixtures {
  const seed = options.seed ?? DEFAULT_SEED;
  const now = options.now ?? DEFAULT_NOW;
  const rng = createRng(seed);
  const chains = buildChains(rng, now, options.dataSource);
  const providers = buildProviders(rng, now, chains);
  const sync = buildSync(rng, now, chains);
  const reorgs = buildReorgs(rng, now, chains);
  const reconciliations = buildReconciliations(rng, now, chains);
  const lanes = buildLanes(rng, chains);
  const messages = buildMessages(rng, now, chains, lanes, options.messageCount ?? 320);
  fillLaneStats(lanes, messages);
  const incidents = buildIncidents(rng, now, chains, lanes, messages, reorgs);
  return {
    now,
    startedAt: now - 6 * 3_600_000,
    chains,
    providers,
    sync,
    reorgs,
    reconciliations,
    lanes,
    messages,
    incidents,
    alertRules: buildAlertRules(),
  };
}

/** Expands a stored message into the detail shape, including timeline and events. */
export function messageDetail(m: MockMessage): MessageDetail {
  const s = m.summary;
  const t = m.timing;
  const sentMs = Date.parse(s.sentAt);
  const finalMs = sentMs + t.finalitySec * 1000;
  const commitMs = finalMs + t.commitSec * 1000;
  const execMs = commitMs + t.execSec * 1000;
  const reached = (stage: MessageState) => {
    const order: MessageState[] = ["sent", "source_finalized", "committed", "executed"];
    const current = s.state === "failed" ? 2 : order.indexOf(s.state);
    return order.indexOf(stage) <= current;
  };
  const finalityRule = {
    id: "source-finality-v1",
    description: "A message is source-finalized once its block is at or below the chain's finalized block.",
    inputs: [
      { label: "Message block", value: String(t.sourceBlock) },
      { label: "Finality policy", value: "Chain finality policy at the time of observation", href: `/api/v1/chains/${s.source.selector}` },
    ],
  };
  const timeline: TimelineEntry[] = [
    {
      stage: "sent",
      status: "done",
      provenance: "observed",
      at: s.sentAt,
      chainSelector: s.source.selector,
      txHash: s.sourceTxHash,
      blockNumber: t.sourceBlock,
      logIndex: (t.sourceBlock % 40) + 1,
      detail: "Message sent on the source chain.",
    },
    reached("source_finalized")
      ? {
          stage: "source_finalized",
          status: "done",
          provenance: "inferred",
          at: new Date(finalMs).toISOString().replace(/\.\d{3}Z$/, "Z"),
          chainSelector: s.source.selector,
          detail: "Source block is at or below the finalized block.",
          rule: finalityRule,
        }
      : {
          stage: "source_finalized",
          status: "pending",
          provenance: "inferred",
          chainSelector: s.source.selector,
          detail: "Waiting for the source block to reach finality.",
          rule: finalityRule,
        },
    reached("committed")
      ? {
          stage: "committed",
          status: "done",
          provenance: "observed",
          at: new Date(commitMs).toISOString().replace(/\.\d{3}Z$/, "Z"),
          chainSelector: s.dest.selector,
          ...(t.commitTxHash ? { txHash: t.commitTxHash } : {}),
          ...(t.commitBlock !== undefined ? { blockNumber: t.commitBlock, logIndex: (t.commitBlock % 12) + 1 } : {}),
          detail: "Commit report accepted on the destination chain.",
        }
      : {
          stage: "committed",
          status: "expected",
          provenance: "inferred",
          chainSelector: s.dest.selector,
          detail: "A commit report is expected after source finality.",
        },
    s.state === "executed"
      ? {
          stage: "executed",
          status: "done",
          provenance: "observed",
          at: new Date(execMs).toISOString().replace(/\.\d{3}Z$/, "Z"),
          chainSelector: s.dest.selector,
          ...(s.destTxHash ? { txHash: s.destTxHash } : {}),
          ...(t.execBlock !== undefined ? { blockNumber: t.execBlock, logIndex: (t.execBlock % 30) + 1 } : {}),
          detail: "Message executed on the destination chain.",
        }
      : s.state === "failed"
        ? {
            stage: "executed",
            status: "failed",
            provenance: "observed",
            at: new Date(execMs).toISOString().replace(/\.\d{3}Z$/, "Z"),
            chainSelector: s.dest.selector,
            ...(s.destTxHash ? { txHash: s.destTxHash } : {}),
            ...(t.execBlock !== undefined ? { blockNumber: t.execBlock, logIndex: (t.execBlock % 30) + 1 } : {}),
            detail: t.failureReason ?? "Execution failed.",
          }
        : {
            stage: "executed",
            status: s.flags.includes("stalled") ? "pending" : "expected",
            provenance: "inferred",
            chainSelector: s.dest.selector,
            detail: s.flags.includes("stalled")
              ? "Execution is overdue: the message was committed but has not executed."
              : "Execution is expected soon after commit.",
          },
  ];
  const events: EventRef[] = [
    {
      chainSelector: s.source.selector,
      blockNumber: t.sourceBlock,
      blockHash: hashFrom(s.messageId, 1),
      txHash: s.sourceTxHash,
      logIndex: (t.sourceBlock % 40) + 1,
      contract: hashFrom(s.laneId, 2).slice(0, 42),
      eventName: "CCIPMessageSent",
      canonical: true,
    },
  ];
  if (s.flags.includes("reorged")) {
    events.unshift({ ...itemAt(events, 0), blockHash: hashFrom(s.messageId, 9), canonical: false });
  }
  if (t.commitTxHash && t.commitBlock !== undefined) {
    events.push({
      chainSelector: s.dest.selector,
      blockNumber: t.commitBlock,
      blockHash: hashFrom(s.messageId, 3),
      txHash: t.commitTxHash,
      logIndex: (t.commitBlock % 12) + 1,
      contract: hashFrom(s.laneId, 4).slice(0, 42),
      eventName: "CommitReportAccepted",
      canonical: true,
    });
  }
  if (s.destTxHash && t.execBlock !== undefined) {
    events.push({
      chainSelector: s.dest.selector,
      blockNumber: t.execBlock,
      blockHash: hashFrom(s.messageId, 5),
      txHash: s.destTxHash,
      logIndex: (t.execBlock % 30) + 1,
      contract: hashFrom(s.laneId, 4).slice(0, 42),
      eventName: "ExecutionStateChanged",
      canonical: true,
    });
  }
  const detail: MessageDetail = {
    ...s,
    feeToken: m.feeToken,
    feeAmount: m.feeAmount,
    dataLength: m.dataLength,
    tokenTransfers: m.tokenTransfers,
    timeline,
    events,
  };
  if (s.state !== "executed" && s.state !== "failed") {
    detail.expectations = {
      sourceFinalityBy: iso(sentMs + t.finalitySec * 1.5 * 1000),
      commitBy: iso(sentMs + (t.finalitySec + 1_800) * 1000),
      executionBy: iso(sentMs + (t.finalitySec + 3_600) * 1000),
      ruleIds: ["source-finality-v1", "lane-latency-p95-v1"],
    };
  }
  return detail;
}

/** Deterministic 32-byte hex derived from a string, for secondary hashes. */
function hashFrom(input: string, salt: number): string {
  let h = 2166136261 ^ salt;
  let out = "0x";
  for (let i = 0; out.length < 66; i++) {
    h ^= input.charCodeAt(i % input.length) + i;
    h = Math.imul(h, 16777619) >>> 0;
    out += (h & 0xff).toString(16).padStart(2, "0");
  }
  return out;
}
