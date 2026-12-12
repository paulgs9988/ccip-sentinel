import { describe, expect, it } from "vitest";
import { config } from "../config";
import { openapi, specOperations } from "../test/openapi";
import { createHandlers, operationSpecs } from "./handlers";
import { server, testFixtures } from "./server";

const specOps = specOperations();

interface SpecParam {
  $ref?: string;
  name?: string;
  schema?: { $ref?: string; items?: { $ref?: string } };
}
interface SpecParamOperation {
  operationId?: string;
  parameters?: SpecParam[];
}
const doc = openapi() as unknown as {
  paths: Record<string, Record<string, unknown>>;
  components: { parameters: Record<string, SpecParam> };
};
const fx = testFixtures();

function samplePath(path: string): string {
  const values: Record<string, string> = {
    chainSelector: fx.chains[0]!.selector,
    incidentId: fx.incidents[0]!.id,
    messageId: fx.messages[0]!.summary.messageId,
  };
  return path.replace(/\{(\w+)\}/g, (_, name: string) => {
    const v = values[name];
    if (!v) throw new Error(`No sample value for path parameter ${name}`);
    return v;
  });
}

describe("mock API coverage", () => {
  it("reads a non-trivial operation list from the API description", () => {
    expect(specOps.length).toBeGreaterThan(10);
  });

  it("registers a handler for exactly the operations in the API description, at the same path", () => {
    const specs = operationSpecs();
    const registered = Object.keys(specs).sort();
    expect(registered).toEqual(specOps.map((o) => o.operationId).sort());
    for (const op of specOps) {
      expect(op.method).toBe("get");
      expect(specs[op.operationId as keyof typeof specs].path).toBe(op.path);
    }
  });

  it.each(specOps)("serves $operationId ($path)", async (op) => {
    const res = await fetch(`${config.apiBaseUrl}${samplePath(op.path)}`);
    expect(res.status).toBe(200);
    expect(res.headers.get("X-Operation-Id")).toBe(op.operationId);
    expect(res.headers.get("X-Request-Id")).toMatch(/^req-mock-/);
    if (op.operationId === "streamEvents") {
      expect(res.headers.get("Content-Type")).toBe("text/event-stream");
      const reader = res.body!.getReader();
      const first = await reader.read();
      expect(new TextDecoder().decode(first.value)).toBe("event: resync\ndata: {}\n\n");
      await reader.cancel();
    } else if (op.operationId === "getMetrics") {
      expect(await res.text()).toContain("ccip_sentinel_up 1");
    } else {
      const body: unknown = await res.json();
      expect(body).toBeTypeOf("object");
    }
  });

  it("answers unknown ids with a Problem carrying the request id", async () => {
    const res = await fetch(`${config.apiBaseUrl}/api/v1/incidents/999999`);
    expect(res.status).toBe(404);
    expect(res.headers.get("Content-Type")).toContain("application/problem+json");
    const body = (await res.json()) as { requestId: string; title: string };
    expect(body.title).toBe("Not Found");
    expect(body.requestId).toBe(res.headers.get("X-Request-Id"));
  });

  it("rejects out-of-range parameters with a 400 Problem", async () => {
    const res = await fetch(`${config.apiBaseUrl}/api/v1/reorgs?limit=500`);
    expect(res.status).toBe(400);
    const body = (await res.json()) as { detail: string };
    expect(body.detail).toMatch(/limit/);
  });

  it("pages with opaque cursors until nextCursor is null", async () => {
    const seen = new Set<string>();
    let cursor: string | null = null;
    let pages = 0;
    do {
      const qs: string = cursor ? `&cursor=${encodeURIComponent(cursor)}` : "";
      const res = await fetch(`${config.apiBaseUrl}/api/v1/messages?limit=100${qs}`);
      const body = (await res.json()) as { items: { messageId: string }[]; nextCursor: string | null };
      for (const m of body.items) seen.add(m.messageId);
      cursor = body.nextCursor;
      pages += 1;
    } while (cursor && pages < 20);
    // Without a state filter every state except orphaned is listed (ARCHITECTURE.md 28.2).
    expect(seen.size).toBe(fx.messages.filter((m) => m.summary.state !== "orphaned").length);
  });

  it("rejects unknown query parameters with a 400 Problem", async () => {
    const res = await fetch(`${config.apiBaseUrl}/api/v1/messages?chain=1`);
    expect(res.status).toBe(400);
    expect(res.headers.get("Content-Type")).toContain("application/problem+json");
    expect(((await res.json()) as { detail: string }).detail).toMatch(/chain/);
  });

  it("requires both lane selectors of the latency statistics, or neither", async () => {
    const [s, d] = [fx.chains[0]!.selector, fx.chains[1]!.selector];
    expect((await fetch(`${config.apiBaseUrl}/api/v1/stats/latency?sourceSelector=${s}`)).status).toBe(400);
    const res = await fetch(`${config.apiBaseUrl}/api/v1/stats/latency?sourceSelector=${s}&destSelector=${d}`);
    expect(res.status).toBe(200);
    const body = (await res.json()) as { sourceSelector: string; destSelector: string; histogram: unknown[] };
    expect([body.sourceSelector, body.destSelector]).toEqual([s, d]);
    expect(body.histogram).toHaveLength(15);
  });

  it("filters by all of the repeated flags, paging on through short and empty pages until nextCursor is null", async () => {
    const found: { flags: string[] }[] = [];
    const sizes: number[] = [];
    let cursor: string | null = null;
    let pages = 0;
    do {
      const qs: string = cursor ? `&cursor=${encodeURIComponent(cursor)}` : "";
      const res = await fetch(`${config.apiBaseUrl}/api/v1/messages?flag=delayed&flag=stalled&limit=200${qs}`);
      const body = (await res.json()) as { items: { flags: string[] }[]; nextCursor: string | null };
      found.push(...body.items);
      sizes.push(body.items.length);
      cursor = body.nextCursor;
      pages += 1;
    } while (cursor && pages < 50);
    expect(cursor).toBeNull();
    // A flag filter examines a bounded number of rows per request (ARCHITECTURE.md 28.2), so some pages are short.
    expect(sizes.slice(0, -1).some((n) => n < 200)).toBe(true);
    const expected = fx.messages.filter((m) => m.summary.state !== "orphaned" && m.summary.flags.includes("delayed") && m.summary.flags.includes("stalled"));
    expect(found).toHaveLength(expected.length);
    expect(found.length).toBeGreaterThan(0);
    for (const m of found) expect(m.flags).toEqual(expect.arrayContaining(["delayed", "stalled"]));
  });

  it("rejects a cursor used with other filters", async () => {
    const first = (await (await fetch(`${config.apiBaseUrl}/api/v1/messages?state=failed&limit=1`)).json()) as { nextCursor: string };
    const res = await fetch(`${config.apiBaseUrl}/api/v1/messages?state=sent&limit=1&cursor=${encodeURIComponent(first.nextCursor)}`);
    expect(res.status).toBe(400);
  });

  it("answers malformed path parameters with 400, not 404", async () => {
    for (const path of [
      "/api/v1/incidents/does-not-exist",
      "/api/v1/incidents/017",
      "/api/v1/incidents/0",
      "/api/v1/incidents/12345678901234567890",
      "/api/v1/chains/abc",
      "/api/v1/chains/0123",
      "/api/v1/chains/18446744073709551616",
      "/api/v1/messages/0x1234",
    ]) {
      const res = await fetch(`${config.apiBaseUrl}${path}`);
      expect([path, res.status]).toEqual([path, 400]);
    }
    expect((await fetch(`${config.apiBaseUrl}/api/v1/chains/18446744073709551615`)).status).toBe(404);
  });

  describe("numeric strings at the edge of their range (ARCHITECTURE.md 28.1)", () => {
    const MAX_SELECTOR = "18446744073709551615";
    const OVER_SELECTOR = "18446744073709551616";
    const MAX_ID = "9223372036854775807";
    const OVER_ID = "9223372036854775808";
    const other = fx.chains[0]!.selector;
    // Every place a ChainSelector, DecimalId or LaneId is accepted, with the status of an in-range value nobody has.
    const places: { op: string; param: string; url: (v: string) => string; max: string; over: string; accepted: number }[] = [
      { op: "getChain", param: "chainSelector", url: (v) => `/api/v1/chains/${v}`, max: MAX_SELECTOR, over: OVER_SELECTOR, accepted: 404 },
      { op: "getIncident", param: "incidentId", url: (v) => `/api/v1/incidents/${v}`, max: MAX_ID, over: OVER_ID, accepted: 404 },
      ...(
        [
          ["listProviders", "providers"],
          ["listSyncStreams", "sync"],
          ["listReorgs", "reorgs"],
          ["listReconciliations", "reconciliations"],
          ["listIncidents", "incidents"],
        ] as const
      ).map(([op, path]) => ({
        op,
        param: "chainSelector",
        url: (v: string) => `/api/v1/${path}?chainSelector=${v}`,
        max: MAX_SELECTOR,
        over: OVER_SELECTOR,
        accepted: 200,
      })),
      { op: "listMessages", param: "sourceSelector", url: (v) => `/api/v1/messages?sourceSelector=${v}`, max: MAX_SELECTOR, over: OVER_SELECTOR, accepted: 200 },
      { op: "listMessages", param: "destSelector", url: (v) => `/api/v1/messages?destSelector=${v}`, max: MAX_SELECTOR, over: OVER_SELECTOR, accepted: 200 },
      { op: "getStatsLatency", param: "sourceSelector", url: (v) => `/api/v1/stats/latency?sourceSelector=${v}&destSelector=${other}`, max: MAX_SELECTOR, over: OVER_SELECTOR, accepted: 200 },
      { op: "getStatsLatency", param: "destSelector", url: (v) => `/api/v1/stats/latency?sourceSelector=${other}&destSelector=${v}`, max: MAX_SELECTOR, over: OVER_SELECTOR, accepted: 200 },
    ];

    it("covers every parameter of the API description that takes such a value", () => {
      const numeric = /#\/components\/schemas\/(ChainSelector|DecimalId|LaneId)$/;
      const found: string[] = [];
      for (const item of Object.values(doc.paths)) {
        for (const op of Object.values(item) as SpecParamOperation[]) {
          if (!op?.operationId) continue;
          for (const raw of op.parameters ?? []) {
            const prm = raw.$ref ? doc.components.parameters[raw.$ref.split("/").pop()!]! : raw;
            const ref = prm.schema?.$ref ?? prm.schema?.items?.$ref ?? "";
            if (numeric.test(ref)) found.push(`${op.operationId} ${prm.name}`);
          }
        }
      }
      expect(found.sort()).toEqual(places.map((p) => `${p.op} ${p.param}`).sort());
    });

    it.each(places)("$op $param accepts the maximum and refuses the maximum plus one", async (p) => {
      expect((await fetch(`${config.apiBaseUrl}${p.url(p.max)}`)).status).toBe(p.accepted);
      const res = await fetch(`${config.apiBaseUrl}${p.url(p.over)}`);
      expect(res.status).toBe(400);
      expect(res.headers.get("Content-Type")).toContain("application/problem+json");
    });
  });

  it("rejects topics= present and empty with 400", async () => {
    const res = await fetch(`${config.apiBaseUrl}/api/v1/stream?topics=`);
    expect(res.status).toBe(400);
  });

  it("rejects times that are not UTC with a trailing Z", async () => {
    const res = await fetch(`${config.apiBaseUrl}/api/v1/messages?sentAfter=${encodeURIComponent("2026-01-01T00:00:00+01:00")}`);
    expect(res.status).toBe(400);
  });

  it("takes no other filter with sort=updatedAt_desc", async () => {
    expect((await fetch(`${config.apiBaseUrl}/api/v1/messages?sort=updatedAt_desc&limit=5`)).status).toBe(200);
    for (const extra of ["state=failed", "flag=delayed", `sourceSelector=${fx.chains[0]!.selector}`, "version=2.0"]) {
      const res = await fetch(`${config.apiBaseUrl}/api/v1/messages?sort=updatedAt_desc&${extra}`);
      expect([extra, res.status]).toEqual([extra, 400]);
    }
  });

  it("answers probes with Cache-Control: no-store and ignores their parameters", async () => {
    for (const path of ["/healthz?x=1", "/readyz?verbose=true"]) {
      const res = await fetch(`${config.apiBaseUrl}${path}`);
      expect(res.status).toBe(200);
      expect(res.headers.get("Cache-Control")).toBe("no-store");
    }
    expect((await fetch(`${config.apiBaseUrl}/metrics?x=1`)).status).toBe(200);
  });

  it("pages lanes sorted by source selector, then destination selector, as numbers", async () => {
    const seen: { source: { selector: string }; dest: { selector: string } }[] = [];
    let cursor: string | null = null;
    let pages = 0;
    do {
      const qs: string = cursor === null ? "" : `&cursor=${encodeURIComponent(cursor)}`;
      const body = (await (await fetch(`${config.apiBaseUrl}/api/v1/lanes?limit=3${qs}`)).json()) as {
        items: typeof seen;
        nextCursor: string | null;
      };
      seen.push(...body.items);
      cursor = body.nextCursor;
      pages += 1;
    } while (cursor !== null && pages < 20);
    expect(cursor).toBeNull();
    expect(pages).toBeGreaterThan(1);
    expect(seen).toHaveLength(fx.lanes.length);
    const keys = seen.map((l) => [BigInt(l.source.selector), BigInt(l.dest.selector)] as const);
    for (let i = 1; i < keys.length; i++) {
      const [a, b] = [keys[i - 1]!, keys[i]!];
      expect(a[0] < b[0] || (a[0] === b[0] && a[1] < b[1])).toBe(true);
    }
  });

  it("resumes a page after the key of the last row, not at an array offset", async () => {
    const db = testFixtures();
    server.use(...createHandlers(db, { baseUrl: config.apiBaseUrl }));
    const first = (await (await fetch(`${config.apiBaseUrl}/api/v1/messages?limit=3`)).json()) as {
      items: { messageId: string; orderingTime: string }[];
      nextCursor: string;
    };
    // A message newer than every row, added between the two requests, would shift an offset; a key does not move.
    const newest = db.messages[0]!;
    const copy = { ...newest, summary: { ...newest.summary, messageId: `0x${"ff".repeat(32)}`, orderingTime: "2099-01-01T00:00:00Z" } };
    db.messages.unshift(copy);
    {
      const second = (await (await fetch(`${config.apiBaseUrl}/api/v1/messages?limit=3&cursor=${encodeURIComponent(first.nextCursor)}`)).json()) as {
        items: { messageId: string }[];
      };
      const all = db.messages
        .filter((m) => m.summary.state !== "orphaned" && m !== copy)
        .map((m) => m.summary)
        .sort((x, y) => y.orderingTime.localeCompare(x.orderingTime) || y.messageId.localeCompare(x.messageId));
      expect(first.items.map((m) => m.messageId)).toEqual(all.slice(0, 3).map((m) => m.messageId));
      expect(second.items.map((m) => m.messageId)).toEqual(all.slice(3, 6).map((m) => m.messageId));
    }
  });

  it("filters messages by repeated state parameters", async () => {
    const res = await fetch(`${config.apiBaseUrl}/api/v1/messages?state=failed&state=sent&limit=200`);
    const body = (await res.json()) as { items: { state: string }[] };
    expect(body.items.length).toBeGreaterThan(0);
    expect(new Set(body.items.map((m) => m.state))).toEqual(new Set(["failed", "sent"]));
  });
});
