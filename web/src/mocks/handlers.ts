import { http, HttpResponse, type HttpHandler } from "msw";
import type { DataMode, OperationId, Problem, SuccessBody, paths, operations } from "../api/types";
import {
  INCIDENT_KINDS,
  INCIDENT_STATUSES,
  LATENCY_STAGES,
  MESSAGE_FLAGS,
  MESSAGE_SORTS,
  MESSAGE_STATES,
  SEVERITIES,
  STREAM_TOPICS,
  type StreamTopic,
} from "../api/types";
import { percentile, iso, messageDetail, type Fixtures } from "./fixtures";
import { HINT_NAMES, type HintName, type StreamHints } from "../api/stream";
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

const SELECTOR = /^[0-9]{1,20}$/;
const HASH32 = /^0x[0-9a-f]{64}$/;
const HEXBYTES = /^0x([0-9a-f]{2})*$/;

function selectorParam(url: URL, name: string): string | undefined {
  const v = url.searchParams.get(name);
  if (v === null) return undefined;
  if (!SELECTOR.test(v)) bad(`${name} must be a decimal chain selector.`);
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
  if (!Number.isFinite(n) || n < min || n > max) bad(`${name} must be between ${min} and ${max}.`);
  return n;
}

function encodeCursor(offset: number): string {
  return btoa(JSON.stringify({ o: offset })).replace(/=+$/, "");
}

function decodeCursor(raw: string | null): number {
  if (raw === null) return 0;
  try {
    const parsed = JSON.parse(atob(raw)) as { o?: unknown };
    if (typeof parsed.o === "number" && Number.isInteger(parsed.o) && parsed.o >= 0) return parsed.o;
  } catch {
    // fall through
  }
  return bad("cursor is not valid.");
}

function paginate<T>(url: URL, items: T[]): { items: T[]; nextCursor: string | null } {
  const limit = numberParam(url, "limit", 1, 200, 50);
  if (!Number.isInteger(limit)) bad("limit must be an integer.");
  const offset = decodeCursor(url.searchParams.get("cursor"));
  const page = items.slice(offset, offset + limit);
  const next = offset + limit < items.length ? encodeCursor(offset + limit) : null;
  return { items: page, nextCursor: next };
}

export function dataModeOf(db: Fixtures): DataMode {
  const sources = new Set(db.chains.map((c) => c.dataSource));
  if (sources.size === 0) return "empty";
  if (sources.size > 1) return "mixed";
  return sources.has("simulated") ? "simulated" : "live";
}

function notFound(what: string): { problem: ProblemInit } {
  return { problem: { title: "Not Found", status: 404, detail: `No ${what} with that id.` } };
}

const LATENCY_BOUNDS = [5, 15, 30, 60, 120, 300, 600, 900, 1_200, 1_500, 1_800, 2_400, 3_600, 7_200];

function createStream(db: Fixtures, request: Request, url: URL, intervalMs: number): ReadableStream<Uint8Array> {
  const raw = url.searchParams.get("topics");
  const topics = raw ? raw.split(",") : [...STREAM_TOPICS];
  for (const t of topics) {
    if (!(STREAM_TOPICS as string[]).includes(t)) bad(`topics must be a comma-separated list of ${STREAM_TOPICS.join(", ")}.`);
  }
  const topicOf: Record<HintName, StreamTopic> = {
    "chain.updated": "chains",
    "provider.updated": "providers",
    "sync.updated": "sync",
    "reorg.detected": "reorgs",
    "incident.updated": "incidents",
    "message.updated": "messages",
  };
  const names = HINT_NAMES.filter((n) => topics.includes(topicOf[n]));
  const encoder = new TextEncoder();
  let timer: ReturnType<typeof setInterval> | undefined;
  let tick = 0;
  const stop = () => {
    if (timer) clearInterval(timer);
    timer = undefined;
  };
  return new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(encoder.encode(": connected\n\n"));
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
  switch (name) {
    case "chain.updated": {
      if (chain.head) {
        chain.head = { ...chain.head, number: chain.head.number + 1, timestamp: at, observedAt: at };
        chain.ingest = { ...chain.ingest, nextBlock: chain.ingest.nextBlock + 1 };
      }
      chain.updatedAt = at;
      return { chainSelector: chain.selector, at } as StreamHints[K];
    }
    case "provider.updated": {
      const p = itemAt(db.providers, tick % db.providers.length);
      p.updatedAt = at;
      return { chainSelector: p.chainSelector, name: p.name, at } as StreamHints[K];
    }
    case "sync.updated": {
      const s = itemAt(db.sync, tick % db.sync.length);
      s.updatedAt = at;
      return { chainSelector: s.chainSelector, stream: s.stream, at } as StreamHints[K];
    }
    case "reorg.detected": {
      const r = itemAt(db.reorgs, 0);
      return { chainSelector: r.chainSelector, reorgId: r.id, depth: r.depth, at } as StreamHints[K];
    }
    case "incident.updated": {
      const i = itemAt(db.incidents, tick % db.incidents.length);
      return { incidentId: i.id, status: i.status, at } as StreamHints[K];
    }
    default: {
      const m = itemAt(db.messages, tick % db.messages.length).summary;
      return { messageId: m.messageId, state: m.state, at } as StreamHints[K];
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
        const c = db.chains.find((x) => x.selector === params.chainSelector);
        return c ? { body: c } : notFound("chain");
      },
    },
    listProviders: {
      path: "/api/v1/providers",
      resolve: ({ db, url }) => {
        const sel = selectorParam(url, "chainSelector");
        return { body: { items: db.providers.filter((p) => !sel || p.chainSelector === sel) } };
      },
    },
    listSyncStreams: {
      path: "/api/v1/sync",
      resolve: ({ db, url }) => {
        const sel = selectorParam(url, "chainSelector");
        return { body: { items: db.sync.filter((s) => !sel || s.chainSelector === sel) } };
      },
    },
    listReorgs: {
      path: "/api/v1/reorgs",
      resolve: ({ db, url }) => {
        const sel = selectorParam(url, "chainSelector");
        return { body: paginate(url, db.reorgs.filter((r) => !sel || r.chainSelector === sel)) };
      },
    },
    listReconciliations: {
      path: "/api/v1/reconciliations",
      resolve: ({ db, url }) => {
        const sel = selectorParam(url, "chainSelector");
        return { body: paginate(url, db.reconciliations.filter((r) => !sel || r.chainSelector === sel)) };
      },
    },
    listIncidents: {
      path: "/api/v1/incidents",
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
        return { body: paginate(url, items) };
      },
    },
    getIncident: {
      path: "/api/v1/incidents/{incidentId}",
      resolve: ({ db, params }) => {
        const i = db.incidents.find((x) => x.id === params.incidentId);
        return i ? { body: i } : notFound("incident");
      },
    },
    getLiveness: { path: "/healthz", resolve: () => ({ body: { status: "ok" } }) },
    getReadiness: {
      path: "/readyz",
      resolve: ({ db }) => ({
        body: {
          status: "ready",
          checks: [
            { name: "database", ok: true },
            { name: "chains", ok: true, detail: `${db.chains.filter((c) => c.status !== "halted").length} of ${db.chains.length} chains syncing` },
          ],
        },
      }),
    },
    getMetrics: {
      path: "/metrics",
      contentType: "text/plain; version=0.0.4",
      resolve: () => ({ body: "# HELP ccip_sentinel_up Whether the service is up.\n# TYPE ccip_sentinel_up gauge\nccip_sentinel_up 1\n" }),
    },
    listLanes: { path: "/api/v1/lanes", resolve: ({ db }) => ({ body: { items: db.lanes } }) },
    listMessages: {
      path: "/api/v1/messages",
      resolve: ({ db, url }) => {
        const source = selectorParam(url, "sourceSelector");
        const dest = selectorParam(url, "destSelector");
        const states = enumList(url, "state", MESSAGE_STATES);
        const flags = enumList(url, "flag", MESSAGE_FLAGS);
        const sender = url.searchParams.get("sender");
        const receiver = url.searchParams.get("receiver");
        const txHash = url.searchParams.get("txHash");
        if (sender !== null && !HEXBYTES.test(sender)) bad("sender must be lowercase 0x-prefixed hex.");
        if (receiver !== null && !HEXBYTES.test(receiver)) bad("receiver must be lowercase 0x-prefixed hex.");
        if (txHash !== null && !HASH32.test(txHash)) bad("txHash must be a 32-byte lowercase hex hash.");
        const after = url.searchParams.get("sentAfter");
        const before = url.searchParams.get("sentBefore");
        const afterMs = after === null ? undefined : Date.parse(after);
        const beforeMs = before === null ? undefined : Date.parse(before);
        if (Number.isNaN(afterMs) || Number.isNaN(beforeMs)) bad("sentAfter and sentBefore must be RFC 3339 timestamps.");
        const q = url.searchParams.get("q")?.trim().toLowerCase();
        if (q !== undefined && (q.length < 1 || q.length > 128)) bad("q must be 1 to 128 characters.");
        const sort = enumParam(url, "sort", MESSAGE_SORTS) ?? "sentAt_desc";
        let items = db.messages
          .map((m) => m.summary)
          .filter((m) => {
            const sent = Date.parse(m.sentAt);
            return (
              (!source || m.source.selector === source) &&
              (!dest || m.dest.selector === dest) &&
              (states.length === 0 || states.includes(m.state)) &&
              (flags.length === 0 || flags.some((f) => m.flags.includes(f))) &&
              (sender === null || m.sender === sender) &&
              (receiver === null || m.receiver === receiver) &&
              (txHash === null || m.sourceTxHash === txHash || m.destTxHash === txHash) &&
              (afterMs === undefined || sent >= afterMs) &&
              (beforeMs === undefined || sent < beforeMs) &&
              (!q ||
                m.messageId.includes(q) ||
                m.sourceTxHash.includes(q) ||
                (m.destTxHash?.includes(q) ?? false) ||
                m.sender.includes(q) ||
                m.receiver.includes(q))
            );
          });
        items = [...items].sort((a, b) =>
          sort === "sentAt_asc"
            ? a.sentAt.localeCompare(b.sentAt) || a.messageId.localeCompare(b.messageId)
            : sort === "updatedAt_desc"
              ? b.updatedAt.localeCompare(a.updatedAt) || a.messageId.localeCompare(b.messageId)
              : b.sentAt.localeCompare(a.sentAt) || a.messageId.localeCompare(b.messageId),
        );
        return { body: paginate(url, items) };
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
      resolve: ({ db, url }) => {
        const windowSeconds = numberParam(url, "windowSeconds", 1, 2_592_000, 86_400);
        const ms = db.messages.map((m) => m.summary).filter((m) => m.ageSeconds <= windowSeconds);
        const byState = MESSAGE_STATES.map((state) => ({ state, count: ms.filter((m) => m.state === state).length })).filter(
          (s) => s.count > 0,
        );
        return {
          body: {
            windowSeconds,
            dataMode: dataModeOf(db),
            messagesTotal: ms.length,
            byState,
            pending: ms.filter((m) => m.state !== "executed" && m.state !== "failed").length,
            failed: ms.filter((m) => m.state === "failed").length,
            stalled: ms.filter((m) => m.flags.includes("stalled")).length,
            openIncidents: db.incidents.filter((i) => i.status === "open").length,
            chainsLive: db.chains.filter((c) => c.status === "live").length,
            chainsTotal: db.chains.length,
          },
        };
      },
    },
    getStatsLatency: {
      path: "/api/v1/stats/latency",
      resolve: ({ db, url }) => {
        const source = selectorParam(url, "sourceSelector");
        const dest = selectorParam(url, "destSelector");
        const stage = enumParam(url, "stage", LATENCY_STAGES) ?? "end_to_end";
        const windowSeconds = numberParam(url, "windowSeconds", 1, 2_592_000, 86_400);
        const samples = db.messages
          .filter(
            (m) =>
              m.summary.ageSeconds <= windowSeconds &&
              (!source || m.summary.source.selector === source) &&
              (!dest || m.summary.dest.selector === dest),
          )
          .flatMap((m) => {
            const s = m.summary.state;
            const t = m.timing;
            if (stage === "source_finality") return s === "sent" ? [] : [t.finalitySec];
            if (stage === "commit") return s === "committed" || s === "executed" || s === "failed" ? [t.commitSec] : [];
            if (stage === "execution") return s === "executed" ? [t.execSec] : [];
            return s === "executed" ? [t.finalitySec + t.commitSec + t.execSec] : [];
          })
          .sort((a, b) => a - b);
        const pct = (p: number) => (samples.length ? percentile(samples, p) : null);
        const body: SuccessBody<"getStatsLatency"> = {
          windowSeconds,
          stage,
          count: samples.length,
          percentiles: { p50: pct(0.5), p90: pct(0.9), p95: pct(0.95), p99: pct(0.99) },
          histogram: LATENCY_BOUNDS.map((le) => ({ leSeconds: le, count: samples.filter((x) => x <= le).length })),
        };
        if (source) body.sourceSelector = source;
        if (dest) body.destSelector = dest;
        return { body };
      },
    },
    listAlertRules: { path: "/api/v1/alerts/rules", resolve: ({ db }) => ({ body: { items: db.alertRules } }) },
    streamEvents: {
      path: "/api/v1/stream",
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
        reply = spec.resolve({ url, params: flat, request, db });
      } catch (err) {
        if (!(err instanceof BadRequest)) throw err;
        reply = { problem: { title: "Bad Request", status: 400, detail: err.message } };
      }
      const headers = { "X-Request-Id": requestId, "X-Operation-Id": operationId };
      if ("problem" in reply) {
        const problem: Problem = { type: "about:blank", ...reply.problem, instance: url.pathname, requestId };
        return HttpResponse.json(problem, {
          status: problem.status,
          headers: { ...headers, "Content-Type": "application/problem+json" },
        });
      }
      if ("stream" in reply) {
        return new HttpResponse(reply.stream, {
          headers: { ...headers, "Content-Type": "text/event-stream", "Cache-Control": "no-cache" },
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
