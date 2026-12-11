import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { parse } from "yaml";
import { describe, expect, it } from "vitest";
import { config } from "../config";
import { operationSpecs } from "./handlers";
import { testFixtures } from "./server";

interface SpecOperation {
  operationId: string;
  method: string;
  path: string;
}

function operationsFromSpec(): SpecOperation[] {
  // Tests run from web/; the API description lives beside it.
  const file = resolve(process.cwd(), "../api/openapi.yaml");
  const doc = parse(readFileSync(file, "utf8")) as { paths: Record<string, Record<string, { operationId?: string }>> };
  const out: SpecOperation[] = [];
  for (const [path, item] of Object.entries(doc.paths)) {
    for (const [method, op] of Object.entries(item)) {
      if (op && typeof op === "object" && op.operationId) out.push({ operationId: op.operationId, method, path });
    }
  }
  return out;
}

const specOps = operationsFromSpec();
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
      expect(new TextDecoder().decode(first.value)).toContain(": connected");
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
    expect(seen.size).toBe(fx.messages.length);
  });

  it("filters messages by repeated state parameters", async () => {
    const res = await fetch(`${config.apiBaseUrl}/api/v1/messages?state=failed&state=sent&limit=200`);
    const body = (await res.json()) as { items: { state: string }[] };
    expect(body.items.length).toBeGreaterThan(0);
    expect(new Set(body.items.map((m) => m.state))).toEqual(new Set(["failed", "sent"]));
  });
});
