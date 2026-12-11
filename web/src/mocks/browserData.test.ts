import type { RequestHandler } from "msw";
import { describe, expect, it, vi } from "vitest";
import { config } from "../config";
import { specOperations } from "../test/openapi";
import { browserMockFixtures, browserMockHandlers } from "./browserData";
import { server, TEST_NOW } from "./server";

// Capture what startMockApi hands to the service worker instead of registering one.
const captured = vi.hoisted(() => ({ handlers: [] as unknown[], started: 0 }));
vi.mock("msw/browser", () => ({
  setupWorker: (...handlers: unknown[]) => {
    captured.handlers = handlers;
    return {
      start: () => {
        captured.started += 1;
        return Promise.resolve(undefined);
      },
    };
  },
}));

const LIVE = /"dataSource":"live"/;

async function bodyText(res: Response): Promise<string> {
  if (res.headers.get("Content-Type") === "text/event-stream") {
    const reader = res.body!.getReader();
    const first = await reader.read();
    await reader.cancel();
    return new TextDecoder().decode(first.value);
  }
  return res.text();
}

async function getJson<T>(path: string): Promise<T> {
  return (await (await fetch(`${config.apiBaseUrl}${path}`)).json()) as T;
}

/** Serves `handlers` and checks that no operation returns live data or a non-simulated mode. */
async function expectOnlySimulated(handlers: RequestHandler[]) {
  server.use(...handlers);
  const chains = await getJson<{ items: { selector: string }[] }>("/api/v1/chains");
  const incidents = await getJson<{ items: { id: string }[] }>("/api/v1/incidents");
  const messages = await getJson<{ items: { messageId: string }[] }>("/api/v1/messages");
  const sample: Record<string, string> = {
    chainSelector: chains.items[0]!.selector,
    incidentId: incidents.items[0]!.id,
    messageId: messages.items[0]!.messageId,
  };
  for (const op of specOperations()) {
    const path = op.path.replace(/\{(\w+)\}/g, (_, n: string) => sample[n] ?? "");
    const res = await fetch(`${config.apiBaseUrl}${path}`);
    expect(res.status, op.operationId).toBe(200);
    const text = await bodyText(res);
    expect(text, op.operationId).not.toMatch(LIVE);
    expect(text, op.operationId).not.toMatch(/"dataMode":"(live|mixed|empty)"/);
  }
  // Every page of every paginated list, not only the first.
  for (const path of ["/api/v1/messages", "/api/v1/incidents", "/api/v1/reorgs", "/api/v1/reconciliations"]) {
    let cursor: string | null = null;
    do {
      const qs: string = cursor ? `&cursor=${encodeURIComponent(cursor)}` : "";
      const res = await fetch(`${config.apiBaseUrl}${path}?limit=200${qs}`);
      const text = await res.text();
      expect(text, path).not.toMatch(LIVE);
      cursor = (JSON.parse(text) as { nextCursor: string | null }).nextCursor;
    } while (cursor);
  }
  expect((await getJson<{ dataMode: string }>("/api/v1/meta")).dataMode).toBe("simulated");
  expect((await getJson<{ dataMode: string }>("/api/v1/stats/overview")).dataMode).toBe("simulated");
}

describe("in-browser mock API", () => {
  it("labels every generated entity as simulated", () => {
    const json = JSON.stringify(browserMockFixtures(TEST_NOW));
    expect(json).not.toMatch(LIVE);
    expect(json).toMatch(/"dataSource":"simulated"/);
  });

  it("builds handlers that never serve live data", async () => {
    await expectOnlySimulated(browserMockHandlers(TEST_NOW, config.apiBaseUrl));
  });

  it("starts the worker with handlers that never serve live data", async () => {
    const { startMockApi } = await import("./browser");
    await startMockApi();
    expect(captured.started).toBe(1);
    expect(captured.handlers.length).toBe(specOperations().length);
    await expectOnlySimulated(captured.handlers as RequestHandler[]);
  });
});
