import { http, HttpResponse, type HttpHandler } from "msw";
import type { DataMode, OperationId, Problem, SuccessBody, paths, operations } from "../api/types";
import {
  INCIDENT_KINDS,
  INCIDENT_STATUSES,
  LATENCY_STAGES,
  MESSAGE_FLAGS,
  MESSAGE_SORTS,
  MESSAGE_STATES,
  MESSAGE_VERSIONS,
  SEVERITIES,
  STREAM_TOPICS,
} from "../api/types";
import { laneCounts, laneJudged, iso, messageDetail, percentile, type Fixtures, type MockMessage } from "./fixtures";
import { HINT_NAMES, HINT_TOPIC, type HintName, type StreamHints } from "../api/stream";
import { itemAt } from "./rng";

/** The API path an operation is served at, computed from the generated schema. */
type PathFor<K extends OperationId> = {
  [P in keyof paths]: paths[P] extends { get: operations[K] } ? P : never;
}[keyof paths];

type ProblemInit = Omit<Problem, "type" | "requestId"> & { type?: string };

/** What a mock resolver returns: a body typed against the schema, or a Problem. */
type Reply<K extends OperationId> = { body: SuccessBody<K> } | { problem: ProblemInit } | { stream: ReadableStream<Uint8Array> };

interface Ctx {
  url: URL;
  params: Record<string, string>;
  request: Request;
  db: Fixtures;
}

interface OperationSpec<K extends OperationId> {
  path: PathFor<K>;
  /** A probe or scrape endpoint: the conventions of /api/v1 do not apply and parameters are ignored (ARCHITECTURE.md 28.1). */
  probe?: boolean;
  /** Query parameters the operation accepts; any other is 400 (ARCHITECTURE.md 28.1). */
  query?: readonly string[];
  contentType?: string;
  resolve: (ctx: Ctx) => Reply<K>;
}

export type OperationSpecs = { [K in OperationId]: OperationSpec<K> };

export interface MockHandlerOptions {
  /** Milliseconds between change hints on the mock stream; 0 disables them. */
  streamIntervalMs?: number;
}

class BadRequest extends Error {}

function bad(detail: string): never {
  throw new BadRequest(detail);
}

const SELECTOR = /^[1-9][0-9]{0,19}$/;
const DECIMAL_ID = /^[1-9][0-9]{0,18}$/;
const MAX_U64 = 18_446_744_073_709_551_615n;
const MAX_I64 = 9_223_372_036_854_775_807n;
const HASH32 = /^0x[0-9a-f]{64}$/;
const HEXBYTES = /^0x([0-9a-f]{2})*$/;
const ADDRESS = /^0x[0-9a-f]{40}$/;
const SEARCH = /^0x([0-9a-f]{40}|[0-9a-f]{64})$/;
/** RFC 3339 in UTC with a trailing Z (ARCHITECTURE.md 28.1). */
const RFC3339_UTC = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?Z$/;
const PAGE = ["limit", "cursor"] as const;

/** A chain selector: positive decimal, no leading zero, within an unsigned 64-bit integer (ARCHITECTURE.md 28.1). */
export function isSelector(v: string): boolean {
  return SELECTOR.test(v) && BigInt(v) <= MAX_U64;
}

/** A DecimalId: positive decimal, no leading zero, within a signed 64-bit integer (ARCHITECTURE.md 28.1). */
export function isDecimalId(v: string): boolean {
  return DECIMAL_ID.test(v) && BigInt(v) <= MAX_I64;
}

function selectorParam(url: URL, name: string): string | undefined {
  const v = url.searchParams.get(name);
  if (v === null) return undefined;
  if (!isSelector(v)) bad(`${name} must be a decimal chain selector.`);
  return v;
}

function enumParam<T extends string>(url: URL, name: string, allowed: readonly T[]): T | undefined {
  const v = url.searchParams.get(name);
  if (v === null) return undefined;
  if (!(allowed as readonly string[]).includes(v)) bad(`${name} must be one of ${allowed.join(", ")}.`);
  return v as T;
}

function enumList<T extends string>(url: URL, name: string, allowed: readonly T[]): T[] {
  const values = url.searchParams.getAll(name);
  for (const v of values) {
    if (!(allowed as readonly string[]).includes(v)) bad(`${name} must be one of ${allowed.join(", ")}.`);
  }
  return values as T[];
}

function numberParam(url: URL, name: string, min: number, max: number, fallback: number): number {
  const raw = url.searchParams.get(name);
  if (raw === null) return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min || n > max) bad(`${name} must be an integer between ${min} and ${max}.`);
  return n;
}

/** The filters of a request, so that a cursor used with other filters is rejected (ARCHITECTURE.md 28.1). */
function filterDigest(url: URL): string {
  return [...url.searchParams.entries()]
    .filter(([k]) => k !== "cursor" && k !== "limit")
    .map(([k, v]) => `${k}=${v}`)
    .sort()
    .join("&");
}

/** A sort key: components compared in order, as strings; numbers are zero-padded so that order is numeric. */
type SortKey = string[];

/** Pads a decimal string so that string order is numeric order. */
export function padDecimal(v: string): string {
  return v.padStart(20, "0");
}

function compareKeys(a: SortKey, b: SortKey): number {
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    const x = a[i] ?? "";
    const y = b[i] ?? "";
    if (x !== y) return x < y ? -1 : 1;
  }
  return 0;
}

/** The cursor names the sort key of the last row examined, and the filters it was issued for (ARCHITECTURE.md 28.1). */
function encodeCursor(url: URL, key: SortKey): string {
  return btoa(JSON.stringify({ k: key, f: filterDigest(url) })).replace(/=+$/, "");
}

function decodeCursor(url: URL, size: number): SortKey | null {
  const raw = url.searchParams.get("cursor");
  if (raw === null) return null;
  let parsed: { k?: unknown; f?: unknown };
  try {
    parsed = JSON.parse(atob(raw)) as { k?: unknown; f?: unknown };
  } catch {
    return bad("cursor is not valid.");
  }
  const k = parsed.k;
  if (!Array.isArray(k) || k.length !== size || !k.every((x) => typeof x === "string")) bad("cursor is not valid.");
  if (parsed.f !== filterDigest(url)) bad("cursor was issued for other filters.");
  return k as SortKey;
}

interface PageOptions<T> {
  /** The sort key of a row: the list is ordered by it, ascending, or descending when `desc`. */
  key: (item: T) => SortKey;
  desc?: boolean;
  /** A filter applied after reading (a flag, ARCHITECTURE.md 28.2). */
  matches?: (item: T) => boolean;
  /** Rows examined per request at most when `matches` is given. */
  scanLimit?: number;
}

/**
 * One page. The rows are sorted by their key and the page resumes after the key the cursor names, by comparison, so a
 * row inserted or removed between requests neither repeats nor shifts the rest. With a filter applied after reading,
 * at most `scanLimit` rows are examined, and the cursor names the last one examined: a page can be short or empty and
 * still have a nextCursor.
 */
function paginate<T>(url: URL, rows: readonly T[], options: PageOptions<T>): { items: T[]; nextCursor: string | null } {
  const limit = numberParam(url, "limit", 1, 200, 50);
  const sign = options.desc ? -1 : 1;
  const keyed = rows.map((item) => ({ item, key: options.key(item) }));
  keyed.sort((a, b) => sign * compareKeys(a.key, b.key));
  const after = decodeCursor(url, keyed[0]?.key.length ?? 0);
  let pos = after === null ? 0 : keyed.findIndex((r) => sign * compareKeys(r.key, after) > 0);
  if (pos < 0) pos = keyed.length;
  const page: T[] = [];
  let examined = 0;
  let last: SortKey | null = null;
  const scanLimit = options.matches ? (options.scanLimit ?? Infinity) : Infinity;
  while (pos < keyed.length && page.length < limit && examined < scanLimit) {
    const row = itemAt(keyed, pos);
    pos += 1;
    examined += 1;
    last = row.key;
    if (!options.matches || options.matches(row.item)) page.push(row.item);
  }
  return { items: page, nextCursor: pos < keyed.length && last !== null ? encodeCursor(url, last) : null };
}

/** Rows a flag filter examines per request in the mock (api.FlagScanLimit is 10,000 in the service). */
export const MOCK_FLAG_SCAN_LIMIT = 60;

export function dataModeOf(db: Fixtures): DataMode {
  const sources = new Set(db.chains.map((c) => c.dataSource));
  if (sources.size > 1) return "mixed";
  return sources.has("simulated") ? "simulated" : "live";
}

function notFound(what: string): { problem: ProblemInit } {
  return { problem: { title: "Not Found", status: 404, detail: `No ${what} with that id.` } };
}

/** Fixed histogram bounds of GET /api/v1/stats/latency (ARCHITECTURE.md 28.4). */
export const LATENCY_BOUNDS = [5, 10, 30, 60, 120, 300, 600, 900, 1_200, 1_800, 3_600, 7_200, 14_400, 43_200, 86_400] as const;

type Stage = (typeof LATENCY_STAGES)[number];

/**
 * The sample of one latency stage in whole seconds, and the time that places it in a window (ARCHITECTURE.md 28.4).
 * "unwitnessed" marks a message left out because its readiness was not witnessed.
 */
function stageSample(m: MockMessage, stage: Stage): { seconds: number; at: number } | "unwitnessed" | null {
  const t = m.times;
  const span = (from: number | null, to: number | null, at: number | null) =>
    from !== null && to !== null && at !== null ? { seconds: Math.max(0, Math.floor((to - from) / 1000)), at } : null;
  switch (stage) {
    case "source_finality":
      if (t.readyHeadTime !== null && t.sentAt !== null && !t.readyWitnessed) return "unwitnessed";
      return span(t.sentAt, t.readyHeadTime, t.readyHeadTime);
    case "commit":
      return m.summary.version === "1.6" ? span(t.sentAt, t.committedAt, t.committedAt) : null;
    case "execution_after_ready":
      if (t.readyHeadTime !== null && t.executedAt !== null && !t.readyWitnessed) return "unwitnessed";
      return span(t.readyHeadTime, t.executedAt, t.executedAt);
    default:
      return span(t.sentAt, t.executedAt, t.executedAt);
  }
}

function createStream(db: Fixtures, request: Request, url: URL, intervalMs: number): ReadableStream<Uint8Array> {
  const raw = url.searchParams.get("topics");
  if (raw === "") bad("topics must not be empty: leave it out to receive every topic.");
  const topics = raw !== null ? raw.split(",") : [...STREAM_TOPICS];
  for (const t of topics) {
    if (!(STREAM_TOPICS as string[]).includes(t)) bad(`topics must be a comma-separated list of ${STREAM_TOPICS.join(", ")}.`);
  }
  const names = HINT_NAMES.filter((n) => {
    const topic = HINT_TOPIC[n];
    return topic !== null && topics.includes(topic);
  });
  const encoder = new TextEncoder();
  let timer: ReturnType<typeof setInterval> | undefined;
  let tick = 0;
  const stop = () => {
    if (timer) clearInterval(timer);
    timer = undefined;
  };
  return new ReadableStream<Uint8Array>({
    start(controller) {
      // Every stream starts with resync (ARCHITECTURE.md 28.6).
      controller.enqueue(encoder.encode("event: resync\ndata: {}\n\n"));
      if (!intervalMs || names.length === 0) return;
      request.signal.addEventListener("abort", stop);
      timer = setInterval(() => {
        tick += 1;
        const name = itemAt(names, tick % names.length);
        try {
          const payload = hintPayload(db, name, tick);
          controller.enqueue(encoder.encode(`event: ${name}\ndata: ${JSON.stringify(payload)}\n\n`));
        } catch {
          stop();
        }
      }, intervalMs);
    },
    cancel: stop,
  });
}

/** Builds a hint and applies the small change it describes to the mock data. */
function hintPayload<K extends HintName>(db: Fixtures, name: K, tick: number): StreamHints[K] {
  const at = iso(Date.now());
  const chain = itemAt(db.chains, tick % db.chains.length);
  const lane = itemAt(db.lanes, tick % db.lanes.length);
  const hint = (p: StreamHints[HintName]) => p as StreamHints[K];
  switch (name) {
    case "chain.updated": {
      if (chain.head) {
        chain.head = { ...chain.head, number: chain.head.number + 1, timestamp: at, observedAt: at };
        if (chain.ingest) chain.ingest = { ...chain.ingest, nextBlock: chain.ingest.nextBlock + 1 };
      }
      chain.updatedAt = at;
      return hint({ chainSelector: chain.selector });
    }
    case "provider.updated": {
      const p = itemAt(db.providers, tick % db.providers.length);
      p.updatedAt = at;
      return hint({ chainSelector: p.chainSelector });
    }
    case "sync.updated": {
      const s = itemAt(db.sync, tick % db.sync.length);
      s.updatedAt = at;
      return hint({ chainSelector: s.chainSelector });
    }
    case "reorg.detected": {
      const r = itemAt(db.reorgs, 0);
      return hint({ reorgId: r.id, chainSelector: r.chainSelector });
    }
    case "incident.updated":
      return hint({ incidentId: itemAt(db.incidents, tick % db.incidents.length).id });
    case "lane.updated":
      return hint({ laneId: lane.id });
    case "messages.changed":
      return hint({ laneId: lane.id, count: 21 + (tick % 5) });
    case "resync":
      return hint({});
    default: {
      const m = itemAt(db.messages, tick % db.messages.length).summary;
      return hint({ messageId: m.messageId, laneId: m.laneId });
    }
  }
}

export function operationSpecs(options: MockHandlerOptions = {}): OperationSpecs {
  const streamIntervalMs = options.streamIntervalMs ?? 0;
  return {
    getMeta: {
      path: "/api/v1/meta",
      resolve: ({ db }) => ({
        body: {
          name: "ccip-sentinel",
          version: "0.1.0-mock",
          schemaVersion: 2,
          commit: "mock",
          builtAt: iso(db.startedAt - 3_600_000),
          startedAt: iso(db.startedAt),
          dataMode: dataModeOf(db),
          notice: "CCIP Sentinel is an independent open-source project and is not affiliated with Chainlink Labs.",
          apiVersion: "v1",
        },
      }),
    },
    listChains: { path: "/api/v1/chains", resolve: ({ db }) => ({ body: { items: db.chains } }) },
    getChain: {
      path: "/api/v1/chains/{chainSelector}",
      resolve: ({ db, params }) => {
        if (!params.chainSelector || !isSelector(params.chainSelector)) bad("chainSelector must be a decimal chain selector.");
        const c = db.chains.find((x) => x.selector === params.chainSelector);
        return c ? { body: c } : notFound("chain");
      },
    },
    listProviders: {
      path: "/api/v1/providers",
      query: ["chainSelector"],
      resolve: ({ db, url }) => {
        const sel = selectorParam(url, "chainSelector");
        return { body: { items: db.providers.filter((p) => !sel || p.chainSelector === sel) } };
      },
    },
    listSyncStreams: {
      path: "/api/v1/sync",
      query: ["chainSelector"],
      resolve: ({ db, url }) => {
        const sel = selectorParam(url, "chainSelector");
        return { body: { items: db.sync.filter((s) => !sel || s.chainSelector === sel) } };
      },
    },
    listReorgs: {
      path: "/api/v1/reorgs",
      query: ["chainSelector", ...PAGE],
      resolve: ({ db, url }) => {
        const sel = selectorParam(url, "chainSelector");
        const rows = db.reorgs.filter((r) => !sel || r.chainSelector === sel);
        return { body: paginate(url, rows, { key: (r) => [r.detectedAt, padDecimal(r.id)], desc: true }) };
      },
    },
    listReconciliations: {
      path: "/api/v1/reconciliations",
      query: ["chainSelector", ...PAGE],
      resolve: ({ db, url }) => {
        const sel = selectorParam(url, "chainSelector");
        const rows = db.reconciliations.filter((r) => !sel || r.chainSelector === sel);
        return { body: paginate(url, rows, { key: (r) => [r.checkedAt, padDecimal(r.id)], desc: true }) };
      },
    },
    listIncidents: {
      path: "/api/v1/incidents",
      query: ["status", "severity", "chainSelector", "kind", ...PAGE],
      resolve: ({ db, url }) => {
        const status = enumParam(url, "status", INCIDENT_STATUSES);
        const severity = enumParam(url, "severity", SEVERITIES);
        const kind = enumParam(url, "kind", INCIDENT_KINDS);
        const sel = selectorParam(url, "chainSelector");
        const items = db.incidents.filter(
          (i) =>
            (!status || i.status === status) &&
            (!severity || i.severity === severity) &&
            (!kind || i.kind === kind) &&
            (!sel || i.chainSelector === sel),
        );
        return { body: paginate(url, items, { key: (i) => [i.openedAt, padDecimal(i.id)], desc: true }) };
      },
    },
    getIncident: {
      path: "/api/v1/incidents/{incidentId}",
      resolve: ({ db, params }) => {
        if (!params.incidentId || !isDecimalId(params.incidentId)) bad("incidentId must be a positive decimal id without a leading zero.");
        const i = db.incidents.find((x) => x.id === params.incidentId);
        return i ? { body: i } : notFound("incident");
      },
    },
    getLiveness: { path: "/healthz", probe: true, resolve: () => ({ body: { status: "ok" } }) },
    getReadiness: {
      path: "/readyz",
      probe: true,
      resolve: ({ db }) => ({
        body: {
          status: "ready",
          checks: [
            { name: "database", ok: true },
            { name: "schema", ok: true, detail: `version 2; ${db.chains.length} chains configured` },
          ],
        },
      }),
    },
    getMetrics: {
      path: "/metrics",
      probe: true,
      contentType: "text/plain; version=0.0.4",
      resolve: () => ({ body: "# HELP ccip_sentinel_up Whether the service is up.\n# TYPE ccip_sentinel_up gauge\nccip_sentinel_up 1\n" }),
    },
    listLanes: {
      path: "/api/v1/lanes",
      query: ["windowSeconds", ...PAGE],
      resolve: ({ db, url }) => {
        const windowSeconds = numberParam(url, "windowSeconds", 1, 2_592_000, 86_400);
        // Sorted by source selector, then destination selector, as unsigned integers (ARCHITECTURE.md 28.1).
        const page = paginate(url, db.lanes, { key: (l) => [padDecimal(l.source.selector), padDecimal(l.dest.selector)] });
        return { body: { ...page, items: page.items.map((lane) => ({ ...lane, counts: laneCounts(lane, db.messages, db.views, db.now, windowSeconds) })) } };
      },
    },
    listMessages: {
      path: "/api/v1/messages",
      query: ["sourceSelector", "destSelector", "state", "flag", "version", "sender", "receiver", "txHash", "sentAfter", "sentBefore", "q", "sort", ...PAGE],
      resolve: ({ db, url }) => {
        const source = selectorParam(url, "sourceSelector");
        const dest = selectorParam(url, "destSelector");
        const states = enumList(url, "state", MESSAGE_STATES);
        const flags = enumList(url, "flag", MESSAGE_FLAGS);
        const version = enumParam(url, "version", MESSAGE_VERSIONS);
        const sender = url.searchParams.get("sender");
        const receiver = url.searchParams.get("receiver");
        const txHash = url.searchParams.get("txHash");
        if (sender !== null && !ADDRESS.test(sender)) bad("sender must be a 20-byte lowercase 0x-prefixed address.");
        if (receiver !== null && !HEXBYTES.test(receiver)) bad("receiver must be lowercase 0x-prefixed hex.");
        if (txHash !== null && !HASH32.test(txHash)) bad("txHash must be a 32-byte lowercase hex hash.");
        const after = url.searchParams.get("sentAfter");
        const before = url.searchParams.get("sentBefore");
        if ((after !== null && !RFC3339_UTC.test(after)) || (before !== null && !RFC3339_UTC.test(before))) bad("sentAfter and sentBefore must be RFC 3339 times in UTC with a trailing Z.");
        const afterMs = after === null ? undefined : Date.parse(after);
        const beforeMs = before === null ? undefined : Date.parse(before);
        const q = url.searchParams.get("q");
        if (q !== null && !SEARCH.test(q)) bad("q must be a 32-byte hash or a 20-byte address in lowercase 0x-prefixed hex.");
        const sort = enumParam(url, "sort", MESSAGE_SORTS) ?? "sentAt_desc";
        if (sort === "updatedAt_desc") {
          // It exists to follow changes and takes no other filter (ARCHITECTURE.md 28.2).
          const others = [...url.searchParams.keys()].filter((k) => k !== "sort" && k !== "limit" && k !== "cursor");
          if (others.length > 0) bad(`sort=updatedAt_desc takes no other filter: ${[...new Set(others)].join(", ")}.`);
        }
        // A 20-byte receiver also matches the same address left-padded to 32 bytes (ARCHITECTURE.md 28.2).
        const receiverForms = receiver === null ? [] : receiver.length === 42 ? [receiver, `0x${"00".repeat(12)}${receiver.slice(2)}`] : [receiver];
        const txHashes = (m: MockMessage) => m.detail.events.map((e) => e.txHash);
        const items = db.messages
          .filter((x) => {
            const m = x.summary;
            const at = x.times.orderingTime;
            return (
              (states.length === 0 ? m.state !== "orphaned" : states.includes(m.state)) &&
              (!source || m.source.selector === source) &&
              (!dest || m.dest.selector === dest) &&
              (!version || m.version === version) &&
              (sender === null || m.sender === sender) &&
              (receiver === null || (m.receiver !== null && receiverForms.includes(m.receiver))) &&
              (txHash === null || txHashes(x).includes(txHash)) &&
              (afterMs === undefined || at >= afterMs) &&
              (beforeMs === undefined || at < beforeMs) &&
              (q === null ||
                (q.length === 66 ? m.messageId === q || txHashes(x).includes(q) : m.sender === q || (m.receiver !== null && [q, `0x${"00".repeat(12)}${q.slice(2)}`].includes(m.receiver))))
            );
          })
          .map((x) => x.summary);
        const key = (m: (typeof items)[number]): SortKey => [sort === "updatedAt_desc" ? m.updatedAt : m.orderingTime, m.messageId];
        const desc = sort !== "sentAt_asc";
        // A flag filter is applied after reading, over at most a scan limit of rows per request (ARCHITECTURE.md 28.2).
        if (flags.length === 0) return { body: paginate(url, items, { key, desc }) };
        return {
          body: paginate(url, items, { key, desc, matches: (m) => flags.every((f) => m.flags.includes(f)), scanLimit: MOCK_FLAG_SCAN_LIMIT }),
        };
      },
    },
    getMessage: {
      path: "/api/v1/messages/{messageId}",
      resolve: ({ db, params }) => {
        if (!params.messageId || !HASH32.test(params.messageId)) bad("messageId must be a 32-byte lowercase hex hash.");
        const m = db.messages.find((x) => x.summary.messageId === params.messageId);
        return m ? { body: messageDetail(m) } : notFound("message");
      },
    },
    getStatsOverview: {
      path: "/api/v1/stats/overview",
      resolve: ({ db }) => {
        const ms = db.messages.map((m) => m.summary);
        const count = (pred: (m: (typeof ms)[number]) => boolean) => ms.filter(pred).length;
        const open = db.incidents.filter((i) => i.status === "open");
        // Some lane that cannot be judged makes every count of late messages a lower bound (ARCHITECTURE.md 28.4).
        const unjudged = db.lanes.some((l) => !laneJudged(l, db.views));
        return {
          body: {
            dataMode: dataModeOf(db),
            messagesByState: {
              sent: count((m) => m.state === "sent"),
              source_finalized: count((m) => m.state === "source_finalized"),
              committed: count((m) => m.state === "committed"),
              failed: count((m) => m.state === "failed"),
              executed: count((m) => m.state === "executed"),
              orphaned: count((m) => m.state === "orphaned"),
            },
            notExecuted: count((m) => ["sent", "source_finalized", "committed", "failed"].includes(m.state)),
            delayed: { count: count((m) => m.flags.includes("delayed")), lowerBound: unjudged },
            stalled: { count: count((m) => m.flags.includes("stalled")), lowerBound: unjudged },
            openIncidents: {
              info: open.filter((i) => i.severity === "info").length,
              warning: open.filter((i) => i.severity === "warning").length,
              critical: open.filter((i) => i.severity === "critical").length,
            },
            chains: {
              syncing: db.chains.filter((c) => c.status === "syncing").length,
              live: db.chains.filter((c) => c.status === "live").length,
              degraded: db.chains.filter((c) => c.status === "degraded").length,
              halted: db.chains.filter((c) => c.status === "halted").length,
              unknown: db.chains.filter((c) => c.status === "unknown").length,
            },
          },
        };
      },
    },
    getStatsLatency: {
      path: "/api/v1/stats/latency",
      query: ["sourceSelector", "destSelector", "stage", "windowSeconds"],
      resolve: ({ db, url }) => {
        const source = selectorParam(url, "sourceSelector");
        const dest = selectorParam(url, "destSelector");
        if ((source === undefined) !== (dest === undefined)) bad("give both sourceSelector and destSelector, or neither.");
        const stage = enumParam(url, "stage", LATENCY_STAGES) ?? "end_to_end";
        const windowSeconds = numberParam(url, "windowSeconds", 1, 2_592_000, 86_400);
        const from = db.now - windowSeconds * 1000;
        const samples: number[] = [];
        let unwitnessedExcluded = 0;
        for (const m of db.messages) {
          if ((source && m.summary.source.selector !== source) || (dest && m.summary.dest.selector !== dest)) continue;
          const sample = stageSample(m, stage);
          if (sample === "unwitnessed") {
            const placed = stage === "source_finality" ? m.times.readyHeadTime : m.times.executedAt;
            if (placed !== null && placed >= from) unwitnessedExcluded += 1;
          } else if (sample && sample.at >= from) samples.push(sample.seconds);
        }
        samples.sort((a, b) => a - b);
        const inferred = stage === "source_finality" || stage === "execution_after_ready";
        return {
          body: {
            dataMode: dataModeOf(db),
            stage,
            provenance: inferred ? "inferred" : "observed",
            rule: inferred ? "source-ready/v1" : null,
            windowSeconds,
            sourceSelector: source ?? null,
            destSelector: dest ?? null,
            count: samples.length,
            unwitnessedExcluded,
            percentiles: {
              p50: percentile(samples, 0.5),
              p90: percentile(samples, 0.9),
              p95: percentile(samples, 0.95),
              p99: percentile(samples, 0.99),
            },
            histogram: LATENCY_BOUNDS.map((le) => ({ leSeconds: le, count: samples.filter((x) => x <= le).length })),
          },
        };
      },
    },
    listAlertRules: { path: "/api/v1/alerts/rules", resolve: ({ db }) => ({ body: db.alertRules }) },
    streamEvents: {
      path: "/api/v1/stream",
      query: ["topics"],
      contentType: "text/event-stream",
      resolve: ({ db, request, url }) => ({ stream: createStream(db, request, url, streamIntervalMs) }),
    },
  };
}

function toMswPath(path: string): string {
  return path.replace(/\{(\w+)\}/g, ":$1");
}

/**
 * Builds MSW handlers for every operation in the API description. `baseUrl` is
 * the API origin; handlers match any origin when it is omitted.
 */
export function createHandlers(db: Fixtures, options: MockHandlerOptions & { baseUrl?: string } = {}): HttpHandler[] {
  const specs = operationSpecs(options);
  let counter = 0;
  const prefix = options.baseUrl ? options.baseUrl.replace(/\/+$/, "") : "*";
  return (Object.keys(specs) as OperationId[]).map((operationId) => {
    const spec = specs[operationId] as OperationSpec<OperationId>;
    return http.get(`${prefix}${toMswPath(spec.path)}`, ({ request, params }) => {
      counter += 1;
      const requestId = `req-mock-${String(counter).padStart(6, "0")}`;
      const url = new URL(request.url);
      const flat: Record<string, string> = {};
      for (const [k, v] of Object.entries(params)) if (typeof v === "string") flat[k] = v;
      let reply: Reply<OperationId>;
      try {
        const allowed = spec.query ?? [];
        if (!spec.probe) {
          for (const name of url.searchParams.keys()) {
            if (!allowed.includes(name)) bad(`unknown query parameter: ${name}`);
          }
        }
        reply = spec.resolve({ url, params: flat, request, db });
      } catch (err) {
        if (!(err instanceof BadRequest)) throw err;
        reply = { problem: { title: "Bad Request", status: 400, detail: err.message } };
      }
      const headers: Record<string, string> = { "X-Request-Id": requestId, "X-Operation-Id": operationId };
      if (spec.path.startsWith("/api/v1/") || spec.path === "/healthz" || spec.path === "/readyz") headers["Cache-Control"] = "no-store";
      if ("problem" in reply) {
        const problem: Problem = { type: "about:blank", ...reply.problem, instance: url.pathname, requestId };
        return HttpResponse.json(problem, {
          status: problem.status,
          headers: { ...headers, "Content-Type": "application/problem+json" },
        });
      }
      if ("stream" in reply) {
        return new HttpResponse(reply.stream, {
          headers: { ...headers, "Content-Type": "text/event-stream" },
        });
      }
      if (typeof reply.body === "string") {
        return new HttpResponse(reply.body, { headers: { ...headers, "Content-Type": spec.contentType ?? "text/plain" } });
      }
      return HttpResponse.json(reply.body as object, { headers });
    });
  });
}

/** A Problem response for any operation, for tests and failure drills. */
export function problemHandler(path: keyof paths, problem: Problem, baseUrl = "*"): HttpHandler {
  return http.get(`${baseUrl === "*" ? "*" : baseUrl.replace(/\/+$/, "")}${toMswPath(path)}`, () =>
    HttpResponse.json(problem, {
      status: problem.status,
      headers: { "Content-Type": "application/problem+json", "X-Request-Id": problem.requestId },
    }),
  );
}
