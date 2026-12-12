import type {
  AlertRule,
  Chain,
  ChainRef,
  DataSource,
  EventRow,
  Incident,
  IncidentKind,
  Lane,
  MessageDetail,
  MessageFlag,
  MessageState,
  MessageSummary,
  MessageVersion,
  Provider,
  Ramp,
  ReconciliationRun,
  Reorg,
  Severity,
  SourceReadiness,
  SyncStream,
  TimelineEntry,
  components,
} from "../api/types";
import { INCIDENT_KINDS } from "../api/types";
import { itemAt, createRng, type Rng } from "./rng";

const ALL_KINDS = INCIDENT_KINDS;

type Schemas = components["schemas"];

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

/** Times of a message in epoch milliseconds, for windows and latency statistics (ARCHITECTURE.md 28.4). */
export interface MessageTimes {
  sentAt: number | null;
  /** The source chain's head time when the message was recorded ready. */
  readyHeadTime: number | null;
  readyWitnessed: boolean;
  committedAt: number | null;
  executedAt: number | null;
  orderingTime: number;
}

export type DestinationView = Schemas["DestinationView"];

export interface MockMessage {
  summary: MessageSummary;
  detail: MessageDetail;
  times: MessageTimes;
}

export interface Fixtures {
  now: number;
  startedAt: number;
  chains: Chain[];
  /** How far the service has seen each chain, by selector (ARCHITECTURE.md 25.1). */
  views: Record<string, DestinationView>;
  providers: Provider[];
  sync: SyncStream[];
  reorgs: Reorg[];
  reconciliations: ReconciliationRun[];
  lanes: Lane[];
  messages: MockMessage[];
  incidents: Incident[];
  alertRules: Schemas["AlertRuleList"];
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
    displayName: "Ethereum",
    networkType: "mainnet",
    dataSource: "live",
    blockTimeSec: 12,
    head: 21_400_000,
    finalityLagBlocks: 64,
    finality: { mode: "tag", safeTag: true, source: "preset", expectedFinalitySeconds: 960 },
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
    finality: { mode: "tag", safeTag: true, source: "preset", expectedFinalitySeconds: 1_140 },
    finalitySec: 1_080,
    status: "live",
  },
  {
    chainId: 43114,
    selector: "6433500567565415381",
    name: "avalanche-mainnet",
    displayName: "Avalanche C-Chain",
    networkType: "mainnet",
    dataSource: "live",
    blockTimeSec: 1,
    head: 54_800_000,
    finalityLagBlocks: 3,
    finality: { mode: "tag", tagOffset: 2, safeTag: false, source: "preset", expectedFinalitySeconds: 10 },
    finalitySec: 10,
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
    finalityLagBlocks: 500,
    finality: { mode: "depth", depth: 500, safeTag: false, source: "preset", expectedFinalitySeconds: 1_020 },
    finalitySec: 1_000,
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
    finality: { mode: "tag", safeTag: true, source: "configured", expectedFinalitySeconds: 10 },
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
    finality: { mode: "tag", safeTag: true, source: "configured", expectedFinalitySeconds: 10 },
    finalitySec: 2,
    status: "syncing",
    statusReason: "Backfill of historical blocks is in progress.",
  },
  {
    chainId: 8453,
    selector: "15971525489660198786",
    name: "base-mainnet",
    displayName: "Base",
    networkType: "mainnet",
    dataSource: "live",
    blockTimeSec: 2,
    head: 23_000_000,
    finalityLagBlocks: 600,
    finality: { mode: "tag", safeTag: true, source: "preset", expectedFinalitySeconds: 1_080 },
    finalitySec: 1_080,
    status: "unknown",
    statusReason: "No ramp of the chain is confirmed yet, so it has no live stream (ARCHITECTURE.md 21.2).",
  },
];

/** A chain the mock does not index: only its selector is known. */
const UNINDEXED_SELECTOR = "124615329519749607";

/** Lanes by index into CHAIN_SEEDS; -1 is the chain that is not indexed. */
const LANE_PAIRS: { s: number; d: number; version: MessageVersion }[] = [
  { s: 0, d: 1, version: "2.0" },
  { s: 1, d: 0, version: "2.0" },
  { s: 0, d: 2, version: "2.0" },
  { s: 2, d: 0, version: "2.0" },
  { s: 0, d: 3, version: "2.0" },
  { s: 3, d: 0, version: "2.0" },
  { s: 1, d: 2, version: "2.0" },
  { s: -1, d: 0, version: "1.6" },
  { s: 0, d: -1, version: "1.6" },
  { s: 4, d: 5, version: "1.6" },
  { s: 5, d: 4, version: "1.6" },
];

const DELAYED_AFTER_SEC = 900;
const STALLED_AFTER_SEC = 7_200;
const MANUAL_THRESHOLD_SEC = 28_800;

function blockAt(seed: ChainSeed, now: number, ms: number): number {
  return Math.max(1, seed.head - Math.round((now - ms) / 1000 / seed.blockTimeSec));
}

function chainRef(chain: Chain): ChainRef {
  return {
    selector: chain.selector,
    indexed: true,
    chainId: chain.chainId,
    name: chain.name,
    displayName: chain.displayName,
    dataSource: chain.dataSource,
  };
}

const UNINDEXED_REF: ChainRef = { selector: UNINDEXED_SELECTOR, indexed: false, chainId: null, name: null, displayName: null, dataSource: null };

function buildChains(rng: Rng, now: number, force?: DataSource): Chain[] {
  return CHAIN_SEEDS.map((s, i) => {
    const lagBlocks = s.status === "syncing" ? 1_840 : s.status === "degraded" ? rng.int(40, 90) : rng.int(0, 3);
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
      ingest: { nextBlock: s.head - lagBlocks + 1, lagBlocks },
      providersHealthy: i === 3 ? 1 : 2,
      providersTotal: i === 3 ? 3 : 2,
      updatedAt: iso(now - rng.int(0, 5) * 1000),
    };
    if (s.statusReason) chain.statusReason = s.statusReason;
    if (s.finality.safeTag) chain.safe = { number: s.head - Math.ceil(s.finalityLagBlocks / 2), hash: rng.hex(32) };
    if (i === 0 || i === 3) chain.lastReorgAt = iso(now - rng.int(10, 300) * 60_000);
    if (s.status === "syncing") delete chain.verifiedThrough;
    if (s.status === "unknown") {
      // Nothing recorded yet, and no live stream until a ramp is confirmed (ARCHITECTURE.md 28.5).
      delete chain.head;
      delete chain.finalized;
      delete chain.safe;
      delete chain.verifiedThrough;
      delete chain.lastReorgAt;
      chain.ingest = null;
    }
    return chain;
  });
}

/**
 * How far the mock has seen each chain. The chains cover the cases of ARCHITECTURE.md 25.1: seen in full, a live stream
 * that began recently, a chain catching up, a chain that is not live, and one with a known hole.
 */
function buildViews(now: number, chains: Chain[]): Record<string, DestinationView> {
  const out: Record<string, DestinationView> = {};
  chains.forEach((c, i) => {
    const live = c.status === "live";
    const headMs = c.head ? Date.parse(c.head.timestamp) : null;
    const liveFrom = iso(now - (i === 1 ? 4 : 72) * 3_600_000);
    const catchingUp = i === 2;
    out[c.selector] = {
      indexed: true,
      status: c.status,
      seenUntil: live && headMs !== null ? iso(headMs - 3_000) : null,
      seenAt: live && headMs !== null ? iso(now - 1_000) : null,
      liveFrom,
      coverageFrom: catchingUp ? iso(now - 2 * 3_600_000) : liveFrom,
      catchingUp,
      incomplete: i === 4,
    };
  });
  return out;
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
    if (c.ingest === null) return;
    const head = c.head?.number ?? 0;
    out.push({
      chainSelector: c.selector,
      chainId: c.chainId,
      dataSource: c.dataSource,
      stream: "live",
      kind: "live",
      fromBlock: Math.max(1, head - rng.int(20_000, 80_000)),
      toBlock: null,
      nextBlock: c.ingest.nextBlock,
      status: c.status === "halted" ? "halted" : "active",
      haltKind: c.status === "halted" ? "range_failed" : null,
      statusReason: c.status === "halted" ? "A range kept failing; it is retried on its own." : null,
      percent: null,
      blocksPerSecond: null,
      etaSeconds: null,
      createdAt: iso(now - 3 * 86_400_000),
      updatedAt: iso(now - rng.int(0, 5) * 1000),
    });
    if (i % 2 === 1 || c.status === "syncing") {
      const from = Math.max(1, head - rng.int(200_000, 900_000));
      const to = Math.max(from, head - rng.int(80_000, 120_000));
      const complete = i === 1;
      const halted = i === 3;
      const pct = complete ? 100 : halted ? 41.7 : Math.round(rng.next() * 900) / 10;
      const next = complete ? to + 1 : Math.round(from + ((to - from) * pct) / 100);
      const updatedAt = now - rng.int(0, 120) * 1000;
      const createdAt = updatedAt - rng.int(1_800, 20_000) * 1000;
      // The mean rate over the stream's whole life, pauses included (ARCHITECTURE.md 28.5).
      const bps = next > from ? Math.round(((next - from) / ((updatedAt - createdAt) / 1000)) * 100) / 100 : null;
      const status = complete ? "complete" : halted ? "halted" : "active";
      out.push({
        chainSelector: c.selector,
        chainId: c.chainId,
        dataSource: c.dataSource,
        stream: `backfill-${from}`,
        kind: "backfill",
        fromBlock: from,
        toBlock: to,
        nextBlock: next,
        status,
        haltKind: halted ? "range_failed" : null,
        statusReason: halted ? `blocks ${next}-${next + 99}: every provider answered with an error; the range is retried on its own` : null,
        percent: pct,
        blocksPerSecond: bps,
        etaSeconds: status === "active" && bps ? Math.round((to - next + 1) / bps) : null,
        createdAt: iso(createdAt),
        updatedAt: iso(updatedAt),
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
    const oldTipNum = Math.max(depth + 1, blockAt(seed, now, at));
    const reorg: Reorg = {
      id: String(n + 1),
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
    const to = Math.max(1_000, (c.finalized?.number ?? 1000) - n * 1000);
    const stored = rng.int(40, 400);
    // One run that could not be confirmed and one that was repaired; the rest match.
    const outcome: ReconciliationRun["outcome"] = n === 7 ? "inconclusive" : n === 23 ? "repaired" : "match";
    const missing = outcome === "match" ? 0 : rng.int(1, 3);
    out.push({
      id: String(n + 1),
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

interface LaneInfo {
  lane: Lane;
  src: ChainSeed | undefined;
  dst: ChainSeed | undefined;
  srcChain: Chain | undefined;
  dstChain: Chain | undefined;
}

/** lane-status/v1 (ARCHITECTURE.md 21.3): the conclusions a side's gates support. */
export function sideStatus(
  role: "onramp" | "offramp",
  gates: Schemas["LaneGates"],
  blockNumber: number,
  checkedAt: string,
  unknownReason: string | null = null,
): Schemas["LaneSideStatus"] {
  const config = role === "onramp" ? [gates.enabled, gates.feeQuoterEnabled] : [gates.enabled];
  const curses = [gates.cursed, gates.globallyCursed, gates.routerCursed];
  return {
    provenance: "inferred",
    rule: "lane-status/v1",
    gates,
    enabled: config.includes(false) ? "disabled" : config.includes(null) ? "unknown" : "enabled",
    cursed: curses.includes(true) ? "cursed" : curses.includes(null) ? "unknown" : "not_cursed",
    blockNumber,
    checkedAt,
    unknownReason,
  };
}

function buildLanes(rng: Rng, now: number, chains: Chain[]): LaneInfo[] {
  return LANE_PAIRS.map(({ s, d, version }, laneIndex) => {
    const srcChain = s < 0 ? undefined : itemAt(chains, s);
    const dstChain = d < 0 ? undefined : itemAt(chains, d);
    const source = srcChain ? chainRef(srcChain) : UNINDEXED_REF;
    const dest = dstChain ? chainRef(dstChain) : UNINDEXED_REF;
    const sides = [srcChain, dstChain].filter((c): c is Chain => c !== undefined);
    const ds: DataSource = sides.some((c) => c.dataSource === "simulated") ? "simulated" : "live";
    const watched = srcChain !== undefined && dstChain !== undefined;
    const status = (chain: Chain, role: "onramp" | "offramp"): Ramp["status"] => {
      if (!watched) return null;
      const gates: Schemas["LaneGates"] = {
        enabled: true,
        feeQuoterEnabled: role === "onramp" ? true : null,
        cursed: false,
        globallyCursed: false,
        routerCursed: false,
      };
      let reason: string | null = null;
      // One lane is disabled on its OffRamp side, and one has a gate that could not be read.
      if (laneIndex === 6 && role === "offramp") gates.enabled = false;
      if (laneIndex === 2 && role === "onramp") {
        gates.routerCursed = null;
        reason = "routerCursed: the contract the Router asks about a global curse is not known";
      }
      return sideStatus(role, gates, chain.head?.number ?? 0, iso(now - rng.int(5, 60) * 1000), reason);
    };
    const ramp = (chain: Chain, type: "OnRamp" | "OffRamp"): Ramp => ({
      address: rng.hex(20),
      chainSelector: chain.selector,
      typeAndVersion: `${type} ${version}.0`,
      family: version,
      supported: true,
      unsupportedReason: null,
      active: true,
      confirmed: true,
      status: status(chain, type === "OnRamp" ? "onramp" : "offramp"),
    });
    const onRamps: Ramp[] = srcChain ? [ramp(srcChain, "OnRamp")] : [];
    const offRamps: Ramp[] = dstChain ? [ramp(dstChain, "OffRamp")] : [];
    // A CCIP 1.5 ramp the Router no longer names, and a new OffRamp that is not confirmed yet (ARCHITECTURE.md 21.1).
    if (laneIndex === 0 && srcChain) {
      onRamps.push({
        address: rng.hex(20),
        chainSelector: srcChain.selector,
        typeAndVersion: "EVM2EVMOnRamp 1.5.0",
        family: null,
        supported: false,
        unsupportedReason: "older_version",
        active: false,
        confirmed: true,
        status: null,
      });
    }
    if (laneIndex === 1 && dstChain) offRamps.push({ ...ramp(dstChain, "OffRamp"), confirmed: false, status: null });
    const lane: Lane = {
      id: `${source.selector}-${dest.selector}`,
      source,
      dest,
      dataSource: ds,
      versions: [version],
      onRamps,
      offRamps,
      counts: { windowSeconds: 86_400, messages: 0, notExecuted: 0, failed: 0, delayed: { count: 0, lowerBound: false }, endToEnd: null },
    };
    return {
      lane,
      src: s < 0 ? undefined : itemAt(CHAIN_SEEDS, s),
      dst: d < 0 ? undefined : itemAt(CHAIN_SEEDS, d),
      srcChain,
      dstChain,
    };
  });
}

/** States that can be seen on a lane, given which of its chains are indexed and its version. */
function possibleStates(info: LaneInfo): MessageState[] {
  if (!info.srcChain) return ["failed", "executed"];
  if (!info.dstChain) return ["sent", "source_finalized", "orphaned"];
  const states: MessageState[] = ["sent", "source_finalized", "failed", "executed", "orphaned"];
  if (info.lane.versions.includes("1.6")) states.push("committed");
  return states;
}

const STATE_WEIGHTS: [MessageState, number][] = [
  ["executed", 0.55],
  ["committed", 0.08],
  ["source_finalized", 0.1],
  ["sent", 0.12],
  ["failed", 0.12],
  ["orphaned", 0.03],
];

function pickState(rng: Rng, allowed: MessageState[]): MessageState {
  let r = rng.next();
  for (const [s, w] of STATE_WEIGHTS) {
    if (r < w) return allowed.includes(s) ? s : itemAt(allowed, allowed.length - 1);
    r -= w;
  }
  return allowed.includes("executed") ? "executed" : itemAt(allowed, 0);
}

function buildMessages(rng: Rng, now: number, lanes: LaneInfo[], views: Record<string, DestinationView>, count: number): MockMessage[] {
  const out: MockMessage[] = [];
  const seqByLane = new Map<string, number>();
  for (let n = 0; n < count; n++) {
    // Every state appears at least once: the first messages take one state each on a lane that allows it.
    const forced = n < STATE_WEIGHTS.length ? itemAt(STATE_WEIGHTS, n)[0] : undefined;
    const fallback = itemAt(lanes, n % lanes.length);
    const info = forced
      ? (lanes.find((l, i) => i >= n % lanes.length && possibleStates(l).includes(forced)) ?? lanes.find((l) => possibleStates(l).includes(forced)) ?? fallback)
      : fallback;
    const state = forced ?? pickState(rng, possibleStates(info));
    out.push(buildMessage(rng, now, info, views, state, seqByLane));
  }
  return out.sort(
    (a, b) => b.summary.orderingTime.localeCompare(a.summary.orderingTime) || b.summary.messageId.localeCompare(a.summary.messageId),
  );
}

/** The inputs of core.AssessMessage (ARCHITECTURE.md 25.1), times in epoch milliseconds. */
export interface AssessInput {
  state: MessageState;
  version: MessageVersion;
  /** Block time of the send; null when the send was not observed. */
  sentAt: number | null;
  ready: boolean;
  readyHeadTime: number | null;
  readyObservedAt: number | null;
  readyWitnessed: boolean;
  view: DestinationView | null;
  delayedAfterSeconds: number;
  stalledAfterSeconds: number;
  committedAt: number | null;
  /** 1.6: the OffRamp's manual-execution threshold; null when not known. */
  manualExecutionThresholdSeconds: number | null;
  reorged: boolean;
}

export interface AssessOutput {
  reason: Schemas["AssessmentReason"];
  flags: MessageFlag[];
  base: number | null;
  baseWitnessed: boolean | null;
  executionDue: number | null;
  stalledAt: number | null;
}

/** The lateness judgement of ARCHITECTURE.md 25.1, as core.AssessMessage makes it. */
export function assessMessage(input: AssessInput): AssessOutput {
  const { state, sentAt, view } = input;
  const out: AssessOutput = { reason: "assessed", flags: [], base: null, baseWitnessed: null, executionDue: null, stalledAt: null };
  let delayed = false;
  let stalled = false;
  if (state === "executed") out.reason = "executed";
  else if (state === "orphaned") out.reason = "orphaned";
  else if (sentAt === null) out.reason = "send_not_observed";
  else if (!input.ready || input.readyHeadTime === null || input.readyObservedAt === null) out.reason = "not_ready";
  else if (!view || !view.indexed) out.reason = "destination_not_indexed";
  else if (view.status !== "live" || view.seenUntil === null || view.seenAt === null) out.reason = "destination_not_live";
  else if (view.incomplete) out.reason = "destination_incomplete";
  else if (view.liveFrom === null || sentAt < Date.parse(view.liveFrom)) out.reason = "before_coverage";
  else if (view.coverageFrom === null || sentAt < Date.parse(view.coverageFrom)) out.reason = "destination_catching_up";
  else {
    const base = input.readyHeadTime;
    const observed = input.readyObservedAt;
    const seenUntil = Date.parse(view.seenUntil);
    const seenAt = Date.parse(view.seenAt);
    // Seen for at least d after readiness, on the chains' clocks and on the service's own (ARCHITECTURE.md 25.1).
    const seenFor = (seconds: number) => seenUntil >= base + seconds * 1000 && seenAt >= observed + seconds * 1000;
    out.base = base;
    out.baseWitnessed = input.readyWitnessed;
    out.executionDue = base + input.delayedAfterSeconds * 1000;
    out.stalledAt = base + input.stalledAfterSeconds * 1000;
    delayed = seenFor(input.delayedAfterSeconds);
    stalled = seenFor(input.stalledAfterSeconds);
  }
  if (delayed) out.flags.push("delayed");
  if (stalled) out.flags.push("stalled");
  if (manualExecutionEligible(input)) out.flags.push("manual_execution_eligible");
  if (input.reorged) out.flags.push("reorged");
  return out;
}

/**
 * A failed message waits for someone to execute it in both families. A committed 1.6 message becomes open to anyone
 * once more than the OffRamp's threshold has passed since the commit, on the destination chain's clock.
 */
function manualExecutionEligible(input: AssessInput): boolean {
  if (input.state === "failed") return true;
  if (input.version !== "1.6" || input.state !== "committed") return false;
  const seenUntil = input.view?.seenUntil ?? null;
  if (input.manualExecutionThresholdSeconds === null || input.committedAt === null || seenUntil === null) return false;
  return Date.parse(seenUntil) - input.committedAt > input.manualExecutionThresholdSeconds * 1000;
}

function buildMessage(
  rng: Rng,
  now: number,
  info: LaneInfo,
  views: Record<string, DestinationView>,
  state: MessageState,
  seqByLane: Map<string, number>,
): MockMessage {
  const { lane, src, dst, srcChain, dstChain } = info;
  const version = itemAt(lane.versions, 0);
  const v16 = version === "1.6";
  const finalitySec = Math.round((src?.finalitySec ?? 600) * (0.85 + rng.next() * 0.4));
  const commitSec = rng.int(40, 600);
  const execSec = rng.int(8, 240);
  const sendObserved = srcChain !== undefined;
  const isReady = sendObserved && state !== "sent" && state !== "orphaned";
  // A committed message always has a canonical commit that covers it; a later state may lack one that was not seen.
  const hasCommit = v16 && dstChain !== undefined && (state === "committed" || ((state === "failed" || state === "executed") && rng.chance(0.9)));
  const attempted = state === "failed" || state === "executed";
  const retried = state === "executed" && rng.chance(0.15);

  let ageSec: number;
  switch (state) {
    case "sent":
      ageSec = rng.int(5, Math.max(6, finalitySec - 5));
      break;
    case "source_finalized":
    case "committed":
      ageSec = finalitySec + (rng.chance(0.25) ? rng.int(STALLED_AFTER_SEC + 60, 20_000) : rng.int(5, DELAYED_AFTER_SEC + 900));
      break;
    case "orphaned":
      ageSec = rng.int(30, 3_000);
      break;
    default:
      ageSec = finalitySec + commitSec + execSec + rng.int(0, 86_000);
  }
  const sentAtMs = now - ageSec * 1000;
  // Readiness is recorded on two clocks (ARCHITECTURE.md 22.3); most sends are witnessed, some were already ready when
  // the service first looked, which makes both times upper bounds.
  const witnessed = isReady && rng.chance(0.85);
  const readyHeadMs = isReady ? sentAtMs + (finalitySec + (witnessed ? 0 : rng.int(60, 1_800))) * 1000 : null;
  const readyObservedMs = readyHeadMs !== null ? readyHeadMs + rng.int(1, 4) * 1000 : null;
  const commitAtMs = hasCommit ? sentAtMs + (finalitySec + commitSec) * 1000 : null;
  const readyAtMs = readyHeadMs;
  const execAtMs = attempted ? sentAtMs + (finalitySec + commitSec + execSec) * 1000 : null;
  const failAtMs = retried && execAtMs !== null ? execAtMs - rng.int(60, 1_800) * 1000 : null;
  const seq = (seqByLane.get(lane.id) ?? 1_000) + 1;
  seqByLane.set(lane.id, seq);

  const messageId = rng.hex(32);
  const sender = sendObserved ? rng.hex(20) : null;
  const receiver = sendObserved ? rng.hex(20) : null;
  const canonical = state !== "orphaned";
  const ref = (seed: ChainSeed, chain: Chain, ms: number, logIndex: number) => {
    const block = blockAt(seed, now, ms);
    return {
      chainSelector: chain.selector,
      blockNumber: block,
      blockHash: rng.hex(32),
      logIndex,
      txHash: rng.hex(32),
      final: canonical && block <= (chain.finalized?.number ?? 0),
    };
  };
  const sendRef = src && srcChain ? ref(src, srcChain, sentAtMs, rng.int(0, 80)) : null;
  const commitRef = dst && dstChain && commitAtMs !== null ? ref(dst, dstChain, commitAtMs, rng.int(0, 40)) : null;
  const failRef = dst && dstChain && failAtMs !== null ? ref(dst, dstChain, failAtMs, rng.int(0, 120)) : null;
  const execRef = dst && dstChain && execAtMs !== null ? ref(dst, dstChain, execAtMs, rng.int(0, 120)) : null;
  const offRamp = lane.offRamps[0]?.address ?? rng.hex(20);
  const onRamp = lane.onRamps[0]?.address ?? rng.hex(20);
  const success = state === "executed";

  const sourceReady: SourceReadiness | null =
    sendRef && src && srcChain
      ? {
          provenance: "inferred",
          rule: "source-ready/v1",
          ready: isReady,
          readyBy: isReady ? "finalized" : null,
          readyBlockNumber: isReady ? sendRef.blockNumber + src.finalityLagBlocks : null,
          readyHeadTime: readyHeadMs !== null ? iso(readyHeadMs) : null,
          readyObservedAt: readyObservedMs !== null ? iso(readyObservedMs) : null,
          witnessed,
          inputs: {
            sendChainSelector: srcChain.selector,
            sendBlockNumber: sendRef.blockNumber,
            requestedFinality: { mode: "finalized", depth: null, raw: v16 ? null : "0x00000000" },
            finalityPolicy: srcChain.finality,
          },
        }
      : null;

  // Assessment, as core.AssessMessage would make it (ARCHITECTURE.md 25.1). reorged holds exactly when some event row
  // of the message is not canonical: all of them for an orphaned message, a replaced copy of the send otherwise.
  const view = dstChain ? (views[dstChain.selector] ?? null) : null;
  const reorged = state === "orphaned" || (sendRef !== null && rng.chance(0.04));
  const manualThreshold = v16 && dstChain ? MANUAL_THRESHOLD_SEC : null;
  const assessment = assessMessage({
    state,
    version,
    sentAt: sendObserved ? sentAtMs : null,
    ready: isReady,
    readyHeadTime: readyHeadMs,
    readyObservedAt: readyObservedMs,
    readyWitnessed: witnessed,
    view,
    delayedAfterSeconds: DELAYED_AFTER_SEC,
    stalledAfterSeconds: STALLED_AFTER_SEC,
    committedAt: commitAtMs,
    manualExecutionThresholdSeconds: manualThreshold,
    reorged,
  });
  const { reason, flags } = assessment;
  const replacedSend =
    reorged && canonical && sendRef
      ? { ...sendRef, blockNumber: sendRef.blockNumber - rng.int(0, 2), blockHash: rng.hex(32), final: false }
      : null;

  const orderingMs = sentAtMs !== null && sendObserved ? sentAtMs : (failAtMs ?? execAtMs ?? sentAtMs);
  const lastWrite = Math.max(readyAtMs ?? 0, commitAtMs ?? 0, execAtMs ?? 0, sendObserved ? sentAtMs : 0);
  const deciding = execRef;
  void readyAtMs;
  const attempts = attempted ? (failRef ? 2 : 1) : 0;
  const summary: MessageSummary = {
    messageId,
    version,
    state,
    stateProvenance: state === "source_finalized" ? "inferred" : "observed",
    dataSource: lane.dataSource,
    laneId: lane.id,
    source: lane.source,
    dest: lane.dest,
    sequenceNumber: seq,
    sender,
    receiver,
    sentAt: sendObserved ? iso(sentAtMs) : null,
    send: sendRef ? { ...sendRef, at: iso(sentAtMs) } : null,
    sourceReady,
    committedAt: commitAtMs !== null ? iso(commitAtMs) : null,
    commit: commitRef && commitAtMs !== null ? { ...commitRef, rootIndex: 0, at: iso(commitAtMs) } : null,
    executedAt: success && execAtMs !== null ? iso(execAtMs) : null,
    execution: deciding && execAtMs !== null ? { ...deciding, at: iso(execAtMs), success, offRamp } : null,
    attempts,
    failedAttempts: state === "failed" ? 1 : failRef ? 1 : 0,
    firstAttemptAt: failAtMs !== null ? iso(failAtMs) : execAtMs !== null ? iso(execAtMs) : null,
    lastAttemptAt: execAtMs !== null ? iso(execAtMs) : null,
    flags,
    assessment: { provenance: "inferred", rule: "execution-delay/v1", reason },
    orderingTime: iso(orderingMs),
    updatedAt: iso(lastWrite + 2_000),
  };

  // Detail.
  const timeline: TimelineEntry[] = [];
  const empty = { sourceReady: null, commit: null, execution: null, anomaly: null } as const;
  const pointer = (r: NonNullable<typeof sendRef>) => ({
    chainSelector: r.chainSelector,
    blockNumber: r.blockNumber,
    blockHash: r.blockHash,
    logIndex: r.logIndex,
    txHash: r.txHash,
  });
  if (sendRef) {
    if (replacedSend) {
      timeline.push({
        ...empty,
        kind: "send",
        status: "done",
        provenance: "observed",
        canonical: false,
        final: false,
        at: iso(sentAtMs),
        ref: pointer(replacedSend),
        detail: "CCIPMessageSent, first seen on a block that a reorganisation replaced.",
      });
    }
    timeline.push({ ...empty, kind: "send", status: "done", provenance: "observed", canonical, final: sendRef.final, at: iso(sentAtMs), ref: pointer(sendRef), detail: "CCIPMessageSent on the source OnRamp." });
    timeline.push({
      ...empty,
      kind: "source_finality",
      status: isReady ? "done" : "pending",
      provenance: "inferred",
      // Not an event row: neither canonical nor final applies (ARCHITECTURE.md 23.4).
      canonical: null,
      final: null,
      at: sourceReady?.readyHeadTime ?? null,
      ref: null,
      sourceReady,
      detail: isReady
        ? witnessed
          ? "The finality the message asked for was reached on the source chain. The service saw it happen: the moment lies between two consecutive recorded positions of the chain."
          : "The finality the message asked for had been reached when the service recorded it. The service did not see it happen, so the recorded time is only an upper bound."
        : "Waiting for the finality the message asked for on the source chain.",
    });
  }
  if (commitRef && commitAtMs !== null) {
    timeline.push({
      ...empty,
      kind: "commit",
      status: "done",
      provenance: "observed",
      canonical,
      final: commitRef.final,
      at: iso(commitAtMs),
      ref: pointer(commitRef),
      commit: {
        offRamp,
        sourceSelector: lane.source.selector,
        onRamp: `0x${"00".repeat(12)}${onRamp.slice(2)}`,
        minSeqNr: Math.max(0, seq - rng.int(0, 10)),
        maxSeqNr: seq + rng.int(0, 10),
        merkleRoot: rng.hex(32),
        blessed: rng.chance(0.5),
        rootIndex: 0,
      },
      detail: "CommitReportAccepted with a Merkle root whose range covers the message's sequence number.",
    });
  }
  if (!v16 && (sendRef || execRef)) {
    timeline.push({
      ...empty,
      kind: "verification",
      status: "not_observable",
      provenance: null,
      canonical: null,
      final: null,
      at: null,
      ref: null,
      detail: "CCIP 2.0 verifies messages off-chain; nothing is recorded on either chain before execution, so this step cannot be observed.",
    });
  }
  const attempt = (r: NonNullable<typeof execRef>, ms: number, ok: boolean): TimelineEntry => ({
    ...empty,
    kind: "execution",
    status: ok ? "done" : "failed",
    provenance: "observed",
    canonical,
    final: r.final,
    at: iso(ms),
    ref: pointer(r),
    execution: {
      success: ok,
      sequenceNumber: seq,
      offRamp,
      returnData: ok ? "0x" : `0x0a8d6e8c${"00".repeat(32)}`,
      messageHash: v16 ? rng.hex(32) : null,
      gasUsed: v16 ? String(rng.int(80_000, 400_000)) : null,
      details: {
        status: "done",
        txFrom: rng.hex(20),
        txTo: offRamp,
        functionSelector: v16 ? "0x3f4e6b2a" : "0x9e3b1c5d",
        manual: v16 ? !ok && rng.chance(0.5) : null,
        verifiers: v16 ? null : [rng.hex(20), rng.hex(20)],
        gasLimitOverride: v16 ? null : false,
      },
    },
    detail: ok ? "ExecutionStateChanged with state success." : "ExecutionStateChanged with state failure.",
  });
  if (failRef && failAtMs !== null) timeline.push(attempt(failRef, failAtMs, false));
  if (execRef && execAtMs !== null) timeline.push(attempt(execRef, execAtMs, success));

  const row = (r: NonNullable<typeof sendRef>, contract: string, eventName: EventRow["eventName"], rootIndex: number | null = null, onCanonical = canonical): EventRow => ({
    ...pointer(r),
    rootIndex,
    contract,
    eventName,
    version,
    canonical: onCanonical,
    final: r.final,
  });
  const events: EventRow[] = [];
  if (replacedSend) events.push(row(replacedSend, onRamp, "CCIPMessageSent", null, false));
  if (sendRef) events.push(row(sendRef, onRamp, "CCIPMessageSent"));
  if (commitRef) events.push(row(commitRef, offRamp, "CommitReportAccepted", 0));
  if (failRef) events.push(row(failRef, offRamp, "ExecutionStateChanged"));
  if (execRef) events.push(row(execRef, offRamp, "ExecutionStateChanged"));

  const latency = (from: number | null, to: number | null, inferred: boolean, lowerBound = false): Schemas["Latency"] | null =>
    from !== null && to !== null
      ? {
          seconds: Math.max(0, Math.floor((to - from) / 1000)),
          provenance: inferred ? "inferred" : "observed",
          rule: inferred ? "source-ready/v1" : null,
          lowerBound,
        }
      : null;
  const sentMs = sendObserved ? sentAtMs : null;
  const executedMs = success ? execAtMs : null;
  const transfers = sendObserved && rng.chance(0.45) ? 1 : 0;
  const detail: MessageDetail = {
    ...summary,
    sendDetails: sendObserved
      ? {
          onRamp,
          bodyDecoded: true,
          feeToken: rng.hex(20),
          feeAmount: String(rng.int(100, 9_000) * 10 ** 11),
          tokenTransfers: Array.from({ length: transfers }, () => {
            const amount = String(rng.int(1, 5_000) * 10 ** rng.int(0, 6));
            return {
              sourcePool: v16 ? rng.hex(20) : rng.hex(32),
              sourceToken: v16 ? null : rng.hex(32),
              destToken: rng.hex(20),
              receiver: v16 ? null : receiver,
              amount,
              requestedAmount: v16 ? null : amount,
            };
          }),
          payloadLength: rng.pick([0, 32, 64, 96, 128, 256]),
          requestedFinality: { mode: "finalized", depth: null, raw: v16 ? null : "0x00000000" },
        }
      : null,
    timeline,
    events,
    expectations: {
      provenance: "inferred",
      rule: "execution-delay/v1",
      reason,
      base: assessment.base !== null ? iso(assessment.base) : null,
      baseWitnessed: assessment.baseWitnessed,
      executionDue: assessment.executionDue !== null ? iso(assessment.executionDue) : null,
      stalledAt: assessment.stalledAt !== null ? iso(assessment.stalledAt) : null,
      inputs: {
        delayedAfterSeconds: DELAYED_AFTER_SEC,
        stalledAfterSeconds: STALLED_AFTER_SEC,
        manualExecutionThresholdSeconds: manualThreshold,
        destination: view ?? {
          indexed: false,
          status: null,
          seenUntil: null,
          seenAt: null,
          liveFrom: null,
          coverageFrom: null,
          catchingUp: false,
          incomplete: false,
        },
      },
    },
    latency: {
      endToEnd: latency(sentMs, executedMs, false),
      commit: latency(sentMs, commitAtMs, false),
      sourceFinality: witnessed ? latency(sentMs, readyHeadMs, true) : null,
      executionAfterReady: latency(readyHeadMs, executedMs, true, !witnessed),
    },
    anomalies: [],
  };
  return {
    summary,
    detail,
    times: { sentAt: sentMs, readyHeadTime: readyHeadMs, readyWitnessed: witnessed, committedAt: commitAtMs, executedAt: executedMs, orderingTime: orderingMs },
  };
}

/** Nearest-rank percentile of ascending samples, as percentile_disc (ARCHITECTURE.md 28.4); null without a sample. */
export function percentile(sorted: number[], p: number): number | null {
  if (sorted.length === 0) return null;
  return itemAt(sorted, Math.max(1, Math.ceil(p * sorted.length)) - 1);
}

/**
 * Whether the lateness of a lane's messages can be judged at all (ARCHITECTURE.md 25.3): a count of late messages on
 * a lane that cannot be judged, or is catching up, is only a lower bound (28.4).
 */
export function laneJudged(lane: Lane, views: Record<string, DestinationView>): boolean {
  const v = lane.dest.indexed ? views[lane.dest.selector] : undefined;
  return Boolean(v && v.status === "live" && v.seenUntil && !v.incomplete && v.liveFrom && v.coverageFrom && !v.catchingUp);
}

/**
 * A lane's figures for the window ending at `now` (ARCHITECTURE.md 28.4). The counts select the messages whose
 * orderingTime lies in the window; the end-to-end percentiles are those of the stage end_to_end, which selects by the
 * time of the execution, so a message sent before the window and executed within it is in the percentiles only.
 */
export function laneCounts(lane: Lane, messages: MockMessage[], views: Record<string, DestinationView>, now: number, windowSeconds: number): Lane["counts"] {
  const from = now - windowSeconds * 1000;
  const onLane = messages.filter((m) => m.summary.laneId === lane.id);
  const ms = onLane.filter((m) => m.times.orderingTime >= from);
  const durations = onLane
    .flatMap((m) =>
      m.times.executedAt !== null && m.times.sentAt !== null && m.times.executedAt >= from ? [Math.floor((m.times.executedAt - m.times.sentAt) / 1000)] : [],
    )
    .sort((a, b) => a - b);
  const p50 = percentile(durations, 0.5);
  const p95 = percentile(durations, 0.95);
  return {
    windowSeconds,
    messages: ms.length,
    notExecuted: ms.filter((m) => ["sent", "source_finalized", "committed", "failed"].includes(m.summary.state)).length,
    failed: ms.filter((m) => m.summary.state === "failed").length,
    delayed: { count: ms.filter((m) => m.summary.flags.includes("delayed")).length, lowerBound: !laneJudged(lane, views) },
    endToEnd: p50 !== null && p95 !== null ? { p50, p95 } : null,
  };
}

const INCIDENT_TEMPLATES: { kind: IncidentKind; severity: Severity; scope: "chain" | "lane"; title: (x: string) => string; summary: string }[] = [
  { kind: "messages_delayed", severity: "warning", scope: "lane", title: (l) => `Messages delayed from ${l}`, summary: "Messages of the lane are past their execution due time." },
  { kind: "head_stalled", severity: "warning", scope: "chain", title: (c) => `${c} head has stopped advancing`, summary: "The block time of the recorded head is older than the chain's head-stall threshold." },
  { kind: "executions_failed", severity: "warning", scope: "lane", title: (l) => `Executions failed from ${l}`, summary: "The destination OffRamp recorded a failed execution for messages of the lane, and no successful one has been seen. That need not be the message's fault (ARCHITECTURE.md 23.1)." },
  { kind: "reorg_beyond_finality", severity: "critical", scope: "chain", title: (c) => `Reorganisation beyond finality on ${c}`, summary: "A block recorded as final was replaced. The live stream halted with kind finality_violation and stays halted until it is resumed by hand (ARCHITECTURE.md 7.7)." },
  { kind: "reconciliation_mismatch", severity: "warning", scope: "chain", title: (c) => `Reconciliation mismatch on ${c}`, summary: "A final range, read again, differed from what was stored." },
  { kind: "finality_stalled", severity: "critical", scope: "chain", title: (c) => `Finality stalled on ${c}`, summary: "The finalized block has stopped following the head for longer than the chain's threshold." },
  { kind: "lane_cursed", severity: "critical", scope: "lane", title: (l) => `Lane cursed: ${l}`, summary: "The last status check found the lane cursed." },
  { kind: "lane_disabled", severity: "info", scope: "lane", title: (l) => `Lane disabled: ${l}`, summary: "The last status check found the lane disabled on one side." },
  { kind: "commit_unexecuted", severity: "warning", scope: "chain", title: (c) => `Committed messages not executed on ${c}`, summary: "Committed sequence numbers have no execution attempt." },
  { kind: "chain_halted", severity: "critical", scope: "chain", title: (c) => `${c} ingestion halted`, summary: "A range kept failing and the live stream halted with kind range_failed. The range is retried on its own; the first success resumes the stream (ARCHITECTURE.md 7.7)." },
  { kind: "all_providers_down", severity: "critical", scope: "chain", title: (c) => `All RPC providers down on ${c}`, summary: "No provider of the chain could be used." },
  { kind: "unsupported_contract", severity: "warning", scope: "chain", title: (c) => `Unsupported contract on ${c}`, summary: "Discovery found a ramp of a version that is not indexed." },
  { kind: "decode_failures", severity: "warning", scope: "chain", title: (c) => `Logs that do not decode on ${c}`, summary: "Logs of indexed contracts are quarantined because they do not decode." },
];

function laneName(l: Lane): string {
  return `${l.source.displayName ?? l.source.selector} to ${l.dest.displayName ?? l.dest.selector}`;
}

function buildIncidents(rng: Rng, now: number, chains: Chain[], lanes: Lane[], messages: MockMessage[], reorgs: Reorg[]): Incident[] {
  const out: Incident[] = [];
  for (let n = 0; n < 22; n++) {
    const t = itemAt(INCIDENT_TEMPLATES, n % INCIDENT_TEMPLATES.length);
    const open = n < 7 || n === 12;
    const openedMs = now - (open ? rng.int(2, 240) : rng.int(300, 4_000)) * 60_000;
    const base = {
      id: String(n + 1),
      kind: t.kind,
      severity: t.severity,
      status: open ? ("open" as const) : ("resolved" as const),
      // Every third resolved incident aged out of its rule's lookback rather than clearing (ARCHITECTURE.md 25.2).
      resolution: open ? null : n % 3 === 0 ? ("expired" as const) : ("cleared" as const),
      openedAt: iso(openedMs),
      updatedAt: iso(openedMs + rng.int(1, 30) * 60_000),
    };
    let inc: Incident;
    if (t.scope === "lane") {
      const indexedLanes = lanes.filter((l) => l.source.indexed && l.dest.indexed);
      const lane = rng.pick(indexedLanes);
      const affected = messages.filter((m) => m.summary.laneId === lane.id && m.summary.state !== "executed" && m.summary.state !== "orphaned");
      const oldest = affected[affected.length - 1]?.summary;
      inc = {
        ...base,
        title: t.title(laneName(lane)),
        summary: t.summary,
        provenance: "inferred",
        dataSource: lane.dataSource,
        laneId: lane.id,
        evidence: [
          { label: "Affected messages", value: String(affected.length) },
          ...(oldest ? [{ label: "Oldest", value: oldest.messageId, href: `/api/v1/messages/${oldest.messageId}` }] : []),
          { label: "Lane", value: lane.id, href: `/api/v1/messages?sourceSelector=${lane.source.selector}&destSelector=${lane.dest.selector}` },
        ],
      };
    } else {
      const ci = t.kind === "reorg_beyond_finality" ? chains.findIndex((c) => c.selector === reorgs.find((r) => r.beyondFinality)?.chainSelector) : rng.pick([0, 1, 2, 3, 3, 4]);
      const c = itemAt(chains, Math.max(0, ci));
      inc = {
        ...base,
        title: t.title(c.displayName),
        summary: t.summary,
        provenance: t.kind === "reconciliation_mismatch" || t.kind === "reorg_beyond_finality" || t.kind === "chain_halted" || t.kind === "decode_failures" ? "observed" : "inferred",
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

function buildAlertRules(chains: Chain[], lanes: Lane[]): Schemas["AlertRuleList"] {
  const perChain = (name: Schemas["ThresholdName"], factor: number) =>
    chains.map((c, i) => ({ name, seconds: Math.max(600, itemAt(CHAIN_SEEDS, i).finalitySec * factor), laneId: null, chainSelector: c.selector }));
  const rules: AlertRule[] = [
    {
      kind: "messages_delayed",
      enabled: true,
      thresholds: [
        { name: "delayedAfter", seconds: DELAYED_AFTER_SEC, laneId: null, chainSelector: null },
        { name: "delayedAfter", seconds: 1_500, laneId: itemAt(lanes, 0).id, chainSelector: null },
        { name: "stalledAfter", seconds: STALLED_AFTER_SEC, laneId: null, chainSelector: null },
        { name: "delayedLookback", seconds: 604_800, laneId: null, chainSelector: null },
      ],
    },
    {
      kind: "executions_failed",
      enabled: true,
      thresholds: [
        { name: "failedAfter", seconds: 600, laneId: null, chainSelector: null },
        { name: "failedLookback", seconds: 86_400, laneId: null, chainSelector: null },
      ],
    },
    {
      kind: "commit_unexecuted",
      enabled: true,
      thresholds: [
        { name: "commitExecutionBudget", seconds: 3_600, laneId: null, chainSelector: null },
        { name: "commitLookback", seconds: 604_800, laneId: null, chainSelector: null },
      ],
    },
    { kind: "finality_stalled", enabled: true, thresholds: perChain("finalityStallAfter", 3) },
    { kind: "head_stalled", enabled: true, thresholds: chains.map((c) => ({ name: "headStallAfter" as const, seconds: 120, laneId: null, chainSelector: c.selector })) },
    { kind: "lane_cursed", enabled: true, thresholds: [] },
    { kind: "lane_disabled", enabled: false, thresholds: [] },
  ];
  return {
    rules,
    channels: [
      { name: "log", type: "log", minSeverity: "info", kinds: [...ALL_KINDS], dataSources: ["live", "simulated"] },
      { name: "ops", type: "webhook", minSeverity: "warning", kinds: [...ALL_KINDS], dataSources: ["live"] },
    ],
  };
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
  const laneInfos = buildLanes(rng, now, chains);
  if (options.dataSource) for (const l of laneInfos) l.lane.dataSource = options.dataSource;
  const lanes = laneInfos.map((l) => l.lane);
  const views = buildViews(now, chains);
  const messages = buildMessages(rng, now, laneInfos, views, options.messageCount ?? 320);
  for (const lane of lanes) lane.counts = laneCounts(lane, messages, views, now, 86_400);
  const incidents = buildIncidents(rng, now, chains, lanes, messages, reorgs);
  return {
    now,
    startedAt: now - 6 * 3_600_000,
    chains,
    views,
    providers,
    sync,
    reorgs,
    reconciliations,
    lanes,
    messages,
    incidents,
    alertRules: buildAlertRules(chains, lanes),
  };
}

/** The detail shape of a stored message, with its timeline and events. */
export function messageDetail(m: MockMessage): MessageDetail {
  return m.detail;
}
