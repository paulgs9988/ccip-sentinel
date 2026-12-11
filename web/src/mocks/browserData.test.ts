import { describe, expect, it } from "vitest";
import { config } from "../config";
import { specOperations } from "../test/openapi";
import { browserMockFixtures, browserMockHandlers } from "./browserData";
import { server, TEST_NOW } from "./server";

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

describe("in-browser mock API", () => {
  it("labels every generated entity as simulated", () => {
    const json = JSON.stringify(browserMockFixtures(TEST_NOW));
    expect(json).not.toMatch(LIVE);
    expect(json).toMatch(/"dataSource":"simulated"/);
  });

  it("never serves a live data source or a non-simulated data mode, on any operation", async () => {
    server.use(...browserMockHandlers(TEST_NOW, config.apiBaseUrl));
    const fx = browserMockFixtures(TEST_NOW);
    const sample: Record<string, string> = {
      chainSelector: fx.chains[0]!.selector,
      incidentId: fx.incidents[0]!.id,
      messageId: fx.messages[0]!.summary.messageId,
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
    const meta = (await (await fetch(`${config.apiBaseUrl}/api/v1/meta`)).json()) as { dataMode: string };
    expect(meta.dataMode).toBe("simulated");
    const stats = (await (await fetch(`${config.apiBaseUrl}/api/v1/stats/overview`)).json()) as { dataMode: string };
    expect(stats.dataMode).toBe("simulated");
  });
});
