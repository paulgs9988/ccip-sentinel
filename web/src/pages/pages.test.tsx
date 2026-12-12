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

  it("links every overview message count to its exact filter", async () => {
    renderApp("/");
    const totals = await screen.findByRole("region", { name: "Totals" }, T);
    const expected = new Map([
      ["Messages", "/messages"],
      ["Not executed", "/messages/pending?state=sent&state=source_finalized&state=committed&state=failed"],
      ["Failed", "/messages/failed?state=failed"],
      ["Delayed", "/messages/delayed?flag=delayed"],
      ["Stalled", "/messages?flag=stalled"],
    ]);
    for (const [label, href] of expected) {
      const item = within(totals).getByText(label, { selector: "dt" }).closest(".headline__item")!;
      expect(within(item as HTMLElement).getByRole("link")).toHaveAttribute("href", href);
    }
  });

  it("opens the stalled card with only flag=stalled and lets the user remove it", async () => {
    const user = userEvent.setup();
    let requestUrl: URL | undefined;
    server.use(http.get("*/api/v1/messages", ({ request }) => {
      requestUrl = new URL(request.url);
      return HttpResponse.json({ items: [], nextCursor: null });
    }));
    const { router } = renderApp("/");
    const totals = await screen.findByRole("region", { name: "Totals" }, T);
    const item = within(totals).getByText("Stalled", { selector: "dt" }).closest(".headline__item")!;
    await user.click(within(item as HTMLElement).getByRole("link"));
    await waitFor(() => expect(requestUrl?.searchParams.getAll("flag")).toEqual(["stalled"]), T);
    expect(requestUrl!.searchParams.has("state")).toBe(false);
    expect(router.state.location.pathname).toBe("/messages");
    const stalled = screen.getByRole("checkbox", { name: "Stalled" });
    expect(stalled).toBeChecked();
    await user.click(stalled);
    await waitFor(() => expect(router.state.location.search).toBe(""), T);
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
    await user.type(screen.getByRole("searchbox"), `0x${"de".repeat(20)}{Enter}`);
    expect(await screen.findByText("No messages match these filters", undefined, T)).toBeInTheDocument();
    const clearButtons = screen.getAllByRole("button", { name: "Clear filters" });
    await user.click(clearButtons[clearButtons.length - 1]!);
    await waitFor(() => expect(router.state.location.search).toBe(""));
    server.events.removeAllListeners();
  });
});

describe("Messages: assessment, search and order", () => {
  it("shows the assessment of every row that is not executed, and says why one could not be judged", async () => {
    renderApp("/messages?limit=200");
    const table = await screen.findByRole("table", { name: "Messages" }, T);
    await waitFor(() => expect(table.querySelectorAll("[data-assessment]").length).toBeGreaterThan(0), T);
    const cells = [...table.querySelectorAll<HTMLElement>("[data-assessment]")];
    const notAssessed = cells.filter((c) => c.dataset.assessment !== "assessed");
    const assessed = cells.filter((c) => c.dataset.assessment === "assessed");
    expect(notAssessed.length).toBeGreaterThan(0);
    for (const c of notAssessed) expect(c).toHaveTextContent(/^Not assessed: /);
    for (const c of assessed) expect(c).toHaveTextContent(/^Assessed: (late|not late)/);
    for (const c of cells) expect(c.querySelector("[data-provenance-badge='inferred']")).not.toBeNull();
  });

  it("refuses a search the API would refuse, says so and sends nothing", async () => {
    const user = userEvent.setup();
    const urls: string[] = [];
    server.events.on("request:start", ({ request }) => {
      if (request.url.includes("/api/v1/messages")) urls.push(request.url);
    });
    const { router } = renderApp("/messages");
    await screen.findByRole("table", { name: "Messages" }, T);
    await waitFor(() => expect(urls.length).toBeGreaterThan(0), T);
    const before = urls.length;
    await user.type(screen.getByRole("searchbox"), "hello world{Enter}");
    expect(await screen.findByRole("alert")).toHaveTextContent("Nothing was searched");
    expect(screen.getByRole("searchbox")).toHaveAttribute("aria-invalid", "true");
    expect(router.state.location.search).toBe("");
    expect(urls.slice(before).some((u) => u.includes("q="))).toBe(false);
  });

  it.each([
    ["a mixed-case (checksum) address", "0x53D4fDF8A4864de4B73e9e5E9a0A20DB132ac1C8"],
    ["an uppercase hash", `0X${"E4C122DB8FB31270".repeat(4)}`],
  ])("submits %s in lowercase, the only case q accepts", async (_, typed) => {
    const user = userEvent.setup();
    const sent: (string | null)[] = [];
    server.events.on("request:start", ({ request }) => {
      if (request.url.includes("/api/v1/messages")) sent.push(new URL(request.url).searchParams.get("q"));
    });
    const { router } = renderApp("/messages");
    await screen.findByRole("table", { name: "Messages" }, T);
    await user.type(screen.getByRole("searchbox"), `  ${typed} {Enter}`);
    const expected = typed.toLowerCase();
    await waitFor(() => expect(new URLSearchParams(router.state.location.search).get("q")).toBe(expected), T);
    await waitFor(() => expect(sent).toContain(expected), T);
    expect(sent.filter((q) => q !== null)).toEqual(sent.filter((q) => q !== null).map(() => expected));
    expect(screen.queryByRole("alert")).toBeNull();
    server.events.removeAllListeners();
  });

  it.each([
    ["text", "hello world"],
    ["hex of no searchable length", `0x${"AB".repeat(19)}`],
    ["hex without the 0x prefix", "53d4fdf8a4864de4b73e9e5e9a0a20db132ac1c8"],
    ["a character that is not hex", `0x${"g".repeat(40)}`],
  ])("refuses %s without a request", async (_, typed) => {
    const user = userEvent.setup();
    const urls: string[] = [];
    server.events.on("request:start", ({ request }) => {
      if (request.url.includes("/api/v1/messages")) urls.push(request.url);
    });
    const { router } = renderApp("/messages");
    await screen.findByRole("table", { name: "Messages" }, T);
    await waitFor(() => expect(urls.length).toBeGreaterThan(0), T);
    const before = urls.length;
    await user.type(screen.getByRole("searchbox"), `${typed}{Enter}`);
    expect(await screen.findByRole("alert")).toHaveTextContent("Nothing was searched");
    expect(router.state.location.search).toBe("");
    expect(urls.slice(before).filter((u) => new URL(u).searchParams.has("q"))).toEqual([]);
    server.events.removeAllListeners();
  });

  it("offers no filter with the order that follows changes, and sends none", async () => {
    const user = userEvent.setup();
    let lastUrl = "";
    server.events.on("request:start", ({ request }) => {
      if (request.url.includes("/api/v1/messages")) lastUrl = request.url;
    });
    const { router } = renderApp("/messages?state=failed");
    await screen.findByRole("table", { name: "Messages" }, T);
    await user.selectOptions(screen.getByRole("combobox", { name: "Order" }), "updatedAt_desc");
    await waitFor(() => expect(router.state.location.search).toBe("?sort=updatedAt_desc"));
    await waitFor(() => expect(lastUrl).toContain("sort=updatedAt_desc"), T);
    expect(new URL(lastUrl).searchParams.has("state")).toBe(false);
    expect(screen.queryByRole("searchbox")).toBeNull();
    expect(screen.queryByRole("checkbox", { name: "Failed" })).toBeNull();
    expect(document.querySelector("[data-filters-unavailable]")).not.toBeNull();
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

describe("Message timeline and latencies", () => {
  it("titles the 2.0 verification step as not observable, never as completed", async () => {
    const fx = testFixtures();
    const m = fx.messages.find((x) => x.summary.version === "2.0" && x.summary.state === "executed")!;
    renderApp(`/messages/${m.summary.messageId}`);
    const timeline = await screen.findByRole("list", { name: "Message lifecycle" }, T);
    expect(within(timeline).getByText("Off-chain verification (not observable)")).toBeInTheDocument();
    expect(within(timeline).queryByText(/Verified off-chain/)).toBeNull();
    expect(within(timeline).queryByText(/reorged out/)).toBeNull();
  });

  it("shows the inferred latencies with their provenance and rule", async () => {
    const fx = testFixtures();
    const m = fx.messages.find((x) => x.summary.state === "executed" && x.summary.sourceReady?.witnessed === true)!;
    renderApp(`/messages/${m.summary.messageId}`);
    await screen.findByRole("list", { name: "Message lifecycle" }, T);
    const inferred = [...document.querySelectorAll<HTMLElement>("[data-latency-provenance='inferred']")];
    expect(inferred).toHaveLength(2);
    for (const el of inferred) {
      expect(el.querySelector("[data-provenance-badge='inferred']")).not.toBeNull();
      expect(el).toHaveTextContent("source-ready/v1");
    }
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

describe("Chains without a live stream", () => {
  it("say not started where the ingest position would be", async () => {
    const fx = testFixtures();
    const c = fx.chains.find((x) => x.ingest === null)!;
    expect(c).toBeDefined();
    renderApp("/chains");
    const table = await screen.findByRole("table", { name: "Chains" }, T);
    await waitFor(() => expect(within(table).getAllByText("Not started").length).toBeGreaterThan(0), T);
    renderApp(`/chains/${c.selector}`);
    expect(await screen.findByText("Not started: no live stream yet", undefined, T)).toBeInTheDocument();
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

  it("says how a halted stream resumes, neutrally", async () => {
    renderApp("/sync");
    const table = await screen.findByRole("table", { name: "Sync streams" });
    await waitFor(() => expect(table.querySelector("[data-halt-kind='range_failed']")).not.toBeNull(), T);
    expect(table.querySelector("[data-halt-kind='range_failed']")).toHaveTextContent("retried on its own");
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

  it("labels an inferred stage with its provenance and rule", async () => {
    renderApp("/latency?stage=execution_after_ready&window=2592000");
    await waitFor(() => expect(document.querySelector("[data-stats-provenance='inferred']")).not.toBeNull(), T);
    const p = document.querySelector<HTMLElement>("[data-stats-provenance]")!;
    expect(p.querySelector("[data-provenance-badge='inferred']")).not.toBeNull();
    expect(p).toHaveTextContent("source-ready/v1");
  });

  it("shows each lane's contract status, and never as healthy when a gate is closed or unknown", async () => {
    const fx = testFixtures();
    renderApp("/latency");
    const lanes = await screen.findByRole("table", { name: "Lanes" }, T);
    await waitFor(() => expect(lanes.querySelectorAll("[data-lane-health]").length).toBe(fx.lanes.length), T);
    const health = [...lanes.querySelectorAll<HTMLElement>("[data-lane-health]")].map((d) => d.dataset.laneHealth);
    expect(health).toContain("disabled");
    expect(health).toContain("unknown");
    expect(health).toContain("open");
    const unknown = lanes.querySelector<HTMLDetailsElement>("[data-lane-health='unknown']")!;
    expect(unknown).toHaveTextContent("Status unknown");
    expect(unknown).toHaveTextContent(/Unknown because routerCursed/);
    expect(unknown.querySelector("[data-provenance-badge='inferred']")).not.toBeNull();
    expect(unknown).toHaveTextContent("lane-status/v1");
    const marks = lanes.textContent ?? "";
    expect(marks).toContain("Unsupported: older version");
    expect(marks).toContain("Not confirmed yet");
    expect(marks).toContain("No longer named by the Router");
  });

  it("reads every page of lanes", async () => {
    const fx = testFixtures();
    const cursors: (string | null)[] = [];
    server.events.on("request:start", ({ request }) => {
      if (request.url.includes("/api/v1/lanes")) cursors.push(new URL(request.url).searchParams.get("cursor"));
    });
    // Pages of one lane each: the dashboard must follow nextCursor to the end.
    server.use(
      http.get("*/api/v1/lanes", ({ request }) => {
        const cursor = new URL(request.url).searchParams.get("cursor");
        const i = cursor === null ? 0 : Number(cursor);
        return HttpResponse.json({ items: [fx.lanes[i]!], nextCursor: i + 1 < fx.lanes.length ? String(i + 1) : null });
      }),
    );
    renderApp("/latency");
    const lanes = await screen.findByRole("table", { name: "Lanes" }, T);
    await waitFor(() => expect(lanes.querySelectorAll("[data-lane-health]").length).toBe(fx.lanes.length), T);
    expect(cursors.length).toBeGreaterThanOrEqual(fx.lanes.length);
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
