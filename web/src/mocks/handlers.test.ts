import { describe, expect, it } from "vitest";
import { config } from "../config";
import { specOperations } from "../test/openapi";
import { operationSpecs } from "./handlers";
import { testFixtures } from "./server";

const specOps = specOperations();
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
    const res = await fetch(`${config.apiBaseUrl}/api/v1/incidents/does-not-exist`);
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

  it("filters messages by repeated state parameters", async () => {
    const res = await fetch(`${config.apiBaseUrl}/api/v1/messages?state=failed&state=sent&limit=200`);
    const body = (await res.json()) as { items: { state: string }[] };
    expect(body.items.length).toBeGreaterThan(0);
    expect(new Set(body.items.map((m) => m.state))).toEqual(new Set(["failed", "sent"]));
  });
});
