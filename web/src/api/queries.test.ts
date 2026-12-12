import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";
import { server, testFixtures } from "../mocks/server";
import { fetchAllLanes, MAX_LANE_PAGES } from "./queries";

const lane = testFixtures().lanes[0]!;

/** Serves /api/v1/lanes one lane per page; `next` names the cursor that follows the page asked for. */
function serveLanes(next: (cursor: string | null) => string | null, onRequest: (cursor: string | null) => void = () => {}) {
  server.use(
    http.get("*/api/v1/lanes", ({ request }) => {
      const cursor = new URL(request.url).searchParams.get("cursor");
      onRequest(cursor);
      return HttpResponse.json({ items: [lane], nextCursor: next(cursor) });
    }),
  );
}

describe("fetchAllLanes", () => {
  it("follows nextCursor past 100 pages until it is null", async () => {
    const PAGES = 150;
    const asked: (string | null)[] = [];
    serveLanes(
      (cursor) => {
        const page = cursor === null ? 1 : Number(cursor.slice(1)) + 1;
        return page < PAGES ? `p${page}` : null;
      },
      (cursor) => asked.push(cursor),
    );
    const { items } = await fetchAllLanes();
    expect(items).toHaveLength(PAGES);
    expect(asked).toHaveLength(PAGES);
    expect(asked[0]).toBeNull();
    expect(asked[PAGES - 1]).toBe(`p${PAGES - 1}`);
  });

  it("fails, rather than paging forever, when the server repeats a cursor", async () => {
    let requests = 0;
    // p1, p2, p3, then back to p2.
    serveLanes(
      (cursor) => ({ null: "p1", p1: "p2", p2: "p3", p3: "p2" })[String(cursor)] ?? null,
      () => (requests += 1),
    );
    await expect(fetchAllLanes()).rejects.toThrow(/repeated the cursor p2/);
    expect(requests).toBe(4);
  });

  it("fails after the named lane-page safety bound", async () => {
    let requests = 0;
    serveLanes(
      (cursor) => `p${cursor === null ? 1 : Number(cursor.slice(1)) + 1}`,
      () => (requests += 1),
    );
    await expect(fetchAllLanes()).rejects.toThrow(`safety limit of ${MAX_LANE_PAGES} pages`);
    expect(requests).toBe(MAX_LANE_PAGES);
  });

  it("stops paging when its signal is aborted", async () => {
    const controller = new AbortController();
    let requests = 0;
    serveLanes(
      (cursor) => `p${cursor === null ? 1 : Number(cursor.slice(1)) + 1}`,
      () => {
        requests += 1;
        if (requests === 3) controller.abort();
      },
    );
    await expect(fetchAllLanes(controller.signal)).rejects.toBeDefined();
    expect(requests).toBe(3);
  });
});
