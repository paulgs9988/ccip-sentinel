import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";
import { DATA_MODES, type SuccessBody } from "../api/types";
import { LATENCY_BOUNDS } from "../mocks/handlers";
import { server, testFixtures } from "../mocks/server";
import { renderApp } from "../test/render";

const T = { timeout: 4_000 };

describe("app shell", () => {
  it("shows navigation, the mock marker, the stream state and the non-affiliation notice", async () => {
    renderApp("/");
    expect(screen.getByRole("navigation", { name: "Main" })).toBeInTheDocument();
    expect(screen.getByText("Mock API")).toBeInTheDocument();
    expect(document.querySelector("[data-stream-state]")).toHaveTextContent(/Polling|Connecting|Live updates|Reconnecting/);
    expect(screen.getByRole("contentinfo")).toHaveTextContent("not affiliated with, sponsored by or endorsed by Chainlink Labs");
    expect(await screen.findByRole("heading", { name: "Overview", level: 1 })).toBeInTheDocument();
  });

  it("renders a not-found view for unknown paths", async () => {
    renderApp("/nope");
    expect(await screen.findByRole("heading", { name: "Page not found" })).toBeInTheDocument();
    expect(screen.getByRole("contentinfo")).toBeInTheDocument();
  });
});

describe("Overview", () => {
  it("summarises chain health, open incidents and sync progress", async () => {
    const fx = testFixtures();
    renderApp("/");
    for (const c of fx.chains) expect((await screen.findAllByRole("link", { name: c.displayName }, T)).length).toBeGreaterThan(0);
    const incidents = await screen.findByRole("table", { name: "Open incidents" });
    await waitFor(() => expect(within(incidents).getAllByRole("row").length).toBeGreaterThan(1), T);
    const backfills = screen.getByRole("table", { name: "Backfills" });
    await waitFor(() => expect(within(backfills).getAllByRole("progressbar").length).toBeGreaterThan(0), T);
    expect(await screen.findByRole("link", { name: String(fx.messages.length) }, T)).toHaveAttribute(
      "href",
      "/messages",
    );
  });
});

describe("Overview aggregate data mode", () => {
  it.each(DATA_MODES)("labels the totals with the %s mode from the stats response", async (mode) => {
    const stats: SuccessBody<"getStatsOverview"> = {
      dataMode: mode,
      messagesByState: { sent: 0, source_finalized: 0, committed: 0, failed: 0, executed: 12, orphaned: 0 },
      notExecuted: 0,
      delayed: { count: 0, lowerBound: false },
      stalled: { count: 0, lowerBound: false },
      openIncidents: { info: 0, warning: 0, critical: 0 },
      chains: { syncing: 0, live: 1, degraded: 0, halted: 0, unknown: 0 },
    };
    server.use(http.get("*/api/v1/stats/overview", () => HttpResponse.json(stats)));
    // The banner (from /meta) reports mixed; the figures must carry their own mode.
    const { container } = renderApp("/");
    const block = await screen.findByRole("region", { name: "Totals" }, T);
    expect(block).toHaveAttribute("data-mode", mode);
    expect(block.querySelector("[data-mode-tag]")).toHaveAttribute("data-mode-tag", mode);
    await waitFor(() => expect(container.querySelector(".mode-banner")).toHaveAttribute("data-mode", "mixed"), T);
  });
});

describe("Messages", () => {
  it("pages forward and back with cursors", async () => {
    const user = userEvent.setup();
    const fx = testFixtures();
    renderApp("/messages");
    const table = await screen.findByRole("table", { name: "Messages" });
    await waitFor(() => expect(within(table).getAllByRole("row")).toHaveLength(51), T);
    const listed = fx.messages.filter((m) => m.summary.state !== "orphaned");
    const first = listed[0]!.summary.messageId;
    expect(within(table).getByRole("link", { name: new RegExp(first.slice(0, 10)) })).toBeInTheDocument();

    const pager = screen.getByRole("navigation", { name: "Messages pages" });
    await user.click(within(pager).getByRole("button", { name: "Next" }));
    await waitFor(() => expect(pager).toHaveTextContent("Page 2"), T);
    const fiftyFirst = listed[50]!.summary.messageId;
    await waitFor(() => expect(within(table).getByRole("link", { name: new RegExp(fiftyFirst.slice(0, 10)) })).toBeInTheDocument(), T);
    await user.click(within(pager).getByRole("button", { name: "Previous" }));
    await waitFor(() => expect(within(table).getByRole("link", { name: new RegExp(first.slice(0, 10)) })).toBeInTheDocument(), T);
  });

  it("filters by state through the URL and offers to clear filters when nothing matches", async () => {
    const user = userEvent.setup();
    let lastUrl = "";
    server.events.on("request:start", ({ request }) => {
      if (request.url.includes("/api/v1/messages")) lastUrl = request.url;
    });
    const { router } = renderApp("/messages");
    await screen.findByRole("table", { name: "Messages" });
    await user.click(screen.getByRole("checkbox", { name: "Failed" }));
    await waitFor(() => expect(router.state.location.search).toBe("?state=failed"));
    await waitFor(() => expect(lastUrl).toContain("state=failed"), T);
    const table = screen.getByRole("table", { name: "Messages" });
    await waitFor(() => {
      const pills = within(table).getAllByText("Failed");
      expect(pills.length).toBeGreaterThan(0);
    }, T);

    server.use(http.get("*/api/v1/messages", () => HttpResponse.json({ items: [], nextCursor: null })));
    await user.type(screen.getByRole("searchbox"), "0xdeadbeef{Enter}");
    expect(await screen.findByText("No messages match these filters", undefined, T)).toBeInTheDocument();
    const clearButtons = screen.getAllByRole("button", { name: "Clear filters" });
    await user.click(clearButtons[clearButtons.length - 1]!);
    await waitFor(() => expect(router.state.location.search).toBe(""));
    server.events.removeAllListeners();
  });
});

describe("Message detail", () => {
  it("shows source and destination transaction references", async () => {
    const fx = testFixtures();
    const m = fx.messages.find((x) => x.summary.state === "executed" && x.summary.send !== null)!.summary;
    renderApp(`/messages/${m.messageId}`);
    expect(await screen.findByRole("button", { name: "Copy source transaction hash" }, T)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Copy destination transaction hash" })).toBeInTheDocument();
    expect(screen.getByRole("table", { name: "On-chain events" })).toBeInTheDocument();
  });
});

describe("Message readiness", () => {
  it.each([true, false])("says in words whether readiness was witnessed (%s)", async (witnessed) => {
    const fx = testFixtures();
    const m = fx.messages.find((x) => x.summary.state === "executed" && x.summary.sourceReady?.witnessed === witnessed)!;
    renderApp(`/messages/${m.summary.messageId}`);
    const timeline = await screen.findByRole("list", { name: "Message lifecycle" }, T);
    expect(within(timeline).getByText(witnessed ? "Witnessed" : "Not witnessed, upper bound")).toBeInTheDocument();
    if (!witnessed) {
      expect(screen.getByText("Not measured: readiness not witnessed")).toBeInTheDocument();
      expect(screen.getByText(/^at least /)).toBeInTheDocument();
    }
  });
});

describe("Reorgs", () => {
  it("shows depth as an upper bound and flags reorgs beyond finality", async () => {
    renderApp("/reorgs");
    const table = await screen.findByRole("table", { name: "Reorgs" });
    await waitFor(() => expect(within(table).getAllByRole("row").length).toBeGreaterThan(1), T);
    expect(within(table).getAllByText(/^≤ \d/).length).toBeGreaterThan(0);
    expect(within(table).getByText("Beyond finality: ingest halted")).toBeInTheDocument();
    expect(within(table).getByText("None survived")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("tab", { name: "Reconciliation runs" }));
    expect(await screen.findByRole("table", { name: "Reconciliation runs" })).toBeInTheDocument();
  });

  it("renders each reconciliation outcome with its own label and tone", async () => {
    const run = testFixtures().reconciliations[0]!;
    const body: SuccessBody<"listReconciliations"> = {
      items: [
        { ...run, id: "r-match", outcome: "match" },
        { ...run, id: "r-repaired", outcome: "repaired", missing: 2 },
        { ...run, id: "r-inconclusive", outcome: "inconclusive", missing: 1 },
      ],
      nextCursor: null,
    };
    server.use(http.get("*/api/v1/reconciliations", () => HttpResponse.json(body)));
    renderApp("/reorgs");
    await userEvent.click(await screen.findByRole("tab", { name: "Reconciliation runs" }));
    const table = await screen.findByRole("table", { name: "Reconciliation runs" });
    const pill = async (status: string) => {
      await waitFor(() => expect(table.querySelector(`[data-status="${status}"]`)).not.toBeNull(), T);
      return table.querySelector<HTMLElement>(`[data-status="${status}"]`)!;
    };
    const match = await pill("match");
    const repaired = await pill("repaired");
    const inconclusive = await pill("inconclusive");
    expect(match).toHaveTextContent("Match");
    expect(repaired).toHaveTextContent("Difference confirmed and repaired");
    expect(inconclusive).toHaveTextContent("Inconclusive, will re-read");
    const tones = [match, repaired, inconclusive].map((el) => [...el.classList].find((c) => c.startsWith("pill--")));
    expect(new Set(tones).size).toBe(3);
  });
});

describe("Incidents", () => {
  it("opens the detail view with evidence linked to dashboard views", async () => {
    const user = userEvent.setup();
    const fx = testFixtures();
    const inc = fx.incidents.find((i) => i.evidence.some((e) => e.href?.startsWith("/api/v1/chains/")))!;
    renderApp("/incidents");
    const link = await screen.findByRole("link", { name: inc.title }, T);
    await user.click(link);
    expect(await screen.findByRole("heading", { level: 2, name: "Evidence" }, T)).toBeInTheDocument();
    const ev = inc.evidence.find((e) => e.href?.startsWith("/api/v1/chains/"))!;
    expect(screen.getByRole("link", { name: ev.value })).toHaveAttribute("href", ev.href!.replace("/api/v1", ""));
  });
});

describe("Providers and Sync", () => {
  it("lists providers with state, circuit and last error, and the chain's data source", async () => {
    renderApp("/providers");
    const table = await screen.findByRole("table", { name: "RPC providers" });
    await waitFor(() => expect(within(table).getAllByText("Circuit open").length).toBeGreaterThan(0), T);
    expect(within(table).getAllByText("Rate limited").length).toBeGreaterThan(0);
  });

  it("lists sync streams with progress", async () => {
    renderApp("/sync");
    const table = await screen.findByRole("table", { name: "Sync streams" });
    await waitFor(() => expect(within(table).getAllByRole("progressbar").length).toBeGreaterThan(0), T);
    expect(within(table).getAllByText("Live tail").length).toBeGreaterThan(0);
  });
});

describe("entities show their own data source, not their chain's", () => {
  // Each case serves one entity labelled simulated whose chain is live, so a page
  // that took the label from the chain would show Live.
  const fx = testFixtures();
  const liveChain = fx.chains.find((c) => c.dataSource === "live")!;
  const onLiveChain = <T extends { chainSelector: string }>(items: T[]) => items.find((i) => i.chainSelector === liveChain.selector)!;

  async function expectOnlySimulatedBadge(table: HTMLElement) {
    await waitFor(() => expect(table.querySelectorAll("[data-source-badge]").length).toBe(1), T);
    const badge = table.querySelector("[data-source-badge]")!;
    expect(badge).toHaveAttribute("data-source-badge", "simulated");
    expect(badge).toHaveTextContent("Simulated");
  }

  it("providers", async () => {
    const body: SuccessBody<"listProviders"> = { items: [{ ...onLiveChain(fx.providers), dataSource: "simulated" }] };
    server.use(http.get("*/api/v1/providers", () => HttpResponse.json(body)));
    renderApp("/providers");
    await expectOnlySimulatedBadge(await screen.findByRole("table", { name: "RPC providers" }));
  });

  it("sync streams", async () => {
    const body: SuccessBody<"listSyncStreams"> = { items: [{ ...onLiveChain(fx.sync), dataSource: "simulated" }] };
    server.use(http.get("*/api/v1/sync", () => HttpResponse.json(body)));
    renderApp("/sync");
    await expectOnlySimulatedBadge(await screen.findByRole("table", { name: "Sync streams" }));
  });

  it("reconciliation runs", async () => {
    const body: SuccessBody<"listReconciliations"> = {
      items: [{ ...onLiveChain(fx.reconciliations), dataSource: "simulated" }],
      nextCursor: null,
    };
    server.use(http.get("*/api/v1/reconciliations", () => HttpResponse.json(body)));
    renderApp("/reorgs");
    await userEvent.click(await screen.findByRole("tab", { name: "Reconciliation runs" }));
    await expectOnlySimulatedBadge(await screen.findByRole("table", { name: "Reconciliation runs" }));
  });
});

describe("Latency", () => {
  it("shows percentiles and a distribution, and narrows to a lane", async () => {
    const user = userEvent.setup();
    const { router } = renderApp("/latency");
    expect(await screen.findByRole("group", { name: /messages per latency range/ }, T)).toBeInTheDocument();
    const percentiles = document.querySelector<HTMLElement>(".percentiles")!;
    expect(within(percentiles).getByText("p95")).toBeInTheDocument();
    const lanes = screen.getByRole("table", { name: "Lanes" });
    await waitFor(() => expect(within(lanes).getAllByRole("button", { name: "Show distribution" }).length).toBeGreaterThan(0), T);
    await user.click(within(lanes).getAllByRole("button", { name: "Show distribution" })[0]!);
    await waitFor(() => expect(router.state.location.search).toMatch(/sourceSelector=\d+&destSelector=\d+/));
  });

  it("explains an empty sample", async () => {
    server.use(
      http.get("*/api/v1/stats/latency", () =>
        HttpResponse.json({
          dataMode: "live",
          stage: "end_to_end",
          provenance: "observed",
          rule: null,
          windowSeconds: 3600,
          sourceSelector: null,
          destSelector: null,
          count: 0,
          unwitnessedExcluded: 0,
          percentiles: { p50: null, p90: null, p95: null, p99: null },
          histogram: LATENCY_BOUNDS.map((leSeconds) => ({ leSeconds, count: 0 })),
        } satisfies SuccessBody<"getStatsLatency">),
      ),
    );
    renderApp("/latency");
    expect(await screen.findByText("No samples in this window", undefined, T)).toBeInTheDocument();
  });
});
