import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { delay, http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";
import { MESSAGE_PRESETS, type MessagePreset } from "./MessagePresetPage";
import type { AlertRuleKind, Lane, Problem, SuccessBody } from "../api/types";
import { appRoutes } from "../app/routes";
import { problemHandler } from "../mocks/handlers";
import { server, testFixtures } from "../mocks/server";
import { renderApp } from "../test/render";
import { formatAbsolute, formatDuration, humanize } from "../ui/format";

const T = { timeout: 4_000 };
const FAILURE: Problem = {
  type: "about:blank",
  title: "Service Unavailable",
  status: 503,
  detail: "The test read failed.",
  instance: "/api/v1/lanes",
  requestId: "req-view-503",
};

describe("registered navigation", () => {
  it("is derived from the route table and exposes every navigable view", async () => {
    renderApp("/");
    const nav = screen.getByRole("navigation", { name: "Main" });
    for (const route of appRoutes.filter((r) => r.nav)) {
      expect(within(nav).getByRole("link", { name: route.nav!.label })).toHaveAttribute("href", `/${route.path}`);
    }
  });

  it("marks only the longest matching navigation entry as current", () => {
    const cases = [
      ...appRoutes.filter((route) => route.nav).map((route) => [`/${route.path}`, route.nav!.label] as const),
      ["/messages/a-message", "Messages"],
      ["/lanes/a-lane", "Lanes"],
      ["/incidents/an-incident", "Incidents"],
      ["/chains/a-chain", "Chains"],
    ] as const;
    for (const [path, label] of cases) {
      const view = renderApp(path);
      const nav = screen.getByRole("navigation", { name: "Main" });
      const current = within(nav).getAllByRole("link").filter((link) => link.getAttribute("aria-current") === "page");
      expect(current, path).toHaveLength(1);
      expect(current[0], path).toHaveTextContent(label);
      view.unmount();
    }
  });
});

describe("Lanes view", () => {
  it("renders every lane from the mock API with versions, health, and counts", async () => {
    const fx = testFixtures();
    renderApp("/lanes");
    const table = await screen.findByRole("table", { name: "Lanes" }, T);
    await waitFor(() => expect(within(table).getAllByRole("row")).toHaveLength(fx.lanes.length + 1), T);
    expect(within(table).getAllByText("Contract health")).toHaveLength(1);
    expect(within(table).getByRole("columnheader", { name: "Not executed" })).toBeInTheDocument();
    expect(within(screen.getByRole("navigation", { name: "Main" })).getByRole("link", { name: "Not executed" })).toHaveAttribute("href", "/messages/pending");
    expect(table.querySelectorAll("[data-lane-health]")).toHaveLength(fx.lanes.length);
    expect(within(table).getAllByText(/CCIP (1\.6|2\.0)/).length).toBeGreaterThan(0);
  });

  it("calls the lane count and navigation entry Not executed", async () => {
    renderApp("/lanes");
    const table = await screen.findByRole("table", { name: "Lanes" }, T);
    expect(within(table).getByRole("columnheader", { name: "Not executed" })).toBeInTheDocument();
    expect(within(screen.getByRole("navigation", { name: "Main" })).getByRole("link", { name: "Not executed" })).toHaveAttribute("href", "/messages/pending");
  });

  it("shows a loading state", () => {
    server.use(http.get("*/api/v1/lanes", async () => { await delay("infinite"); return HttpResponse.json({ items: [], nextCursor: null }); }));
    const { unmount } = renderApp("/lanes");
    expect(screen.getByText("Loading lanes…")).toBeInTheDocument();
    unmount();
  });

  it("shows the empty state", async () => {
    server.use(http.get("*/api/v1/lanes", () => HttpResponse.json({ items: [], nextCursor: null })));
    renderApp("/lanes");
    expect(await screen.findByText("No lanes", undefined, T)).toBeInTheDocument();
  });

  it("shows the API error and request id", async () => {
    server.use(problemHandler("/api/v1/lanes", FAILURE));
    renderApp("/lanes");
    expect(await screen.findByRole("alert", undefined, T)).toHaveTextContent("Service Unavailable");
    expect(screen.getByText("req-view-503")).toBeInTheDocument();
  });
});

describe("Lane detail view", () => {
  it("renders gates, visible absolute read times, and exact message links", async () => {
    const fx = testFixtures();
    const lane = fx.lanes.find((l) => [...l.onRamps, ...l.offRamps].some((r) => r.status?.gates.routerCursed === null && r.status?.unknownReason))!;
    renderApp(`/lanes/${lane.id}`);
    expect(await screen.findByRole("heading", { level: 1, name: /to/ }, T)).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Thresholds in effect" })).toBeInTheDocument();
    expect(screen.getAllByText("The contract consulted by the Router must not report a global curse.").length).toBeGreaterThan(0);
    expect(screen.getByText(lane.onRamps[0]!.status!.unknownReason!)).toBeInTheDocument();
    expect(screen.getAllByText("Unknown").length).toBeGreaterThan(0);
    expect(screen.getAllByText(formatAbsolute(lane.onRamps[0]!.status!.checkedAt!)).length).toBeGreaterThan(0);
    const messageNav = screen.getByRole("navigation", { name: "Messages on this lane" });
    expect(within(messageNav).getByRole("link", { name: "All" })).toHaveAttribute("href", `/messages?sourceSelector=${lane.source.selector}&destSelector=${lane.dest.selector}`);
    expect(within(messageNav).getByRole("link", { name: "Not executed" })).toHaveAttribute("href", `/messages/pending?sourceSelector=${lane.source.selector}&destSelector=${lane.dest.selector}&state=sent&state=source_finalized&state=committed&state=failed`);
    expect(within(messageNav).getByRole("link", { name: "Delayed or stalled" })).toHaveAttribute("href", `/messages/delayed?sourceSelector=${lane.source.selector}&destSelector=${lane.dest.selector}&flag=delayed`);
    expect(within(messageNav).getByRole("link", { name: "Failed" })).toHaveAttribute("href", `/messages/failed?sourceSelector=${lane.source.selector}&destSelector=${lane.dest.selector}&state=failed`);
  });

  it("shows every effective threshold in the correct unit", async () => {
    const lane = testFixtures().lanes[0]!;
    renderApp(`/lanes/${lane.id}`);
    await screen.findByRole("heading", { level: 1, name: /to/ }, T);
    const expected = new Map([
      ["Delayed after", "25m"],
      ["Stalled after", "2h"],
      ["Delay lookback", "7d"],
      ["Failure age", "10m"],
      ["Failure lookback", "24h"],
      ["Commit execution budget", "1h"],
      ["Commit lookback", "7d"],
    ]);
    for (const [label, value] of expected) {
      const row = screen.getByText(label, { selector: "dt" }).closest(".kv__row")!;
      expect(within(row as HTMLElement).getByText(value)).toBeInTheDocument();
    }
  });

  it("uses the lane-specific threshold override", async () => {
    const lane = testFixtures().lanes[0]!;
    renderApp(`/lanes/${lane.id}`);
    await screen.findByRole("heading", { level: 1, name: /to/ }, T);
    const row = screen.getByText("Delayed after", { selector: "dt" }).closest(".kv__row")!;
    expect(within(row as HTMLElement).getByText("25m")).toBeInTheDocument();
    expect(within(row as HTMLElement).queryByText("15m")).toBeNull();
    expect(row).toHaveTextContent("Lane override");
  });

  it("announces when a gate blocks the lane", async () => {
    const base = testFixtures().lanes[0]!;
    const status = base.onRamps[0]!.status!;
    const lane: Lane = {
      ...base,
      onRamps: [{ ...base.onRamps[0]!, status: { ...status, cursed: "cursed", gates: { ...status.gates, cursed: true } } }],
      offRamps: [],
    };
    server.use(http.get("*/api/v1/lanes", () => HttpResponse.json({ items: [lane], nextCursor: null })));
    renderApp(`/lanes/${lane.id}`);
    expect(await screen.findByLabelText("Cursed; blocks lane", undefined, T)).toBeInTheDocument();
  });

  it("shows exact ungrouped gate block numbers", async () => {
    const base = testFixtures().lanes[0]!;
    const status = base.onRamps[0]!.status!;
    const lane: Lane = { ...base, onRamps: [{ ...base.onRamps[0]!, status: { ...status, blockNumber: 123456789 } }], offRamps: [] };
    server.use(http.get("*/api/v1/lanes", () => HttpResponse.json({ items: [lane], nextCursor: null })));
    renderApp(`/lanes/${lane.id}`);
    expect((await screen.findAllByText("123456789", undefined, T)).length).toBeGreaterThan(0);
    expect(screen.queryByText("123,456,789")).toBeNull();
  });

  it("resolves the requested lane direction", async () => {
    const lanes = testFixtures().lanes;
    const lane = lanes[0]!;
    const reverse = lanes.find((candidate) => candidate.source.selector === lane.dest.selector && candidate.dest.selector === lane.source.selector)!;
    expect(reverse).toBeDefined();
    renderApp(`/lanes/${lane.id}`);
    const heading = await screen.findByRole("heading", { level: 1, name: /to/ }, T);
    const links = within(heading).getAllByRole("link");
    expect(links[0]).toHaveAttribute("href", `/chains/${lane.source.selector}`);
    expect(links[1]).toHaveAttribute("href", `/chains/${lane.dest.selector}`);
  });

  it("finds a lane on the second API page using the maximum page size", async () => {
    const base = testFixtures().lanes[0]!;
    const target: Lane = { ...base, id: "second-page-lane" };
    const firstPage = Array.from({ length: 200 }, (_, index) => ({ ...base, id: `first-page-${index}` }));
    const requests: URL[] = [];
    server.use(http.get("*/api/v1/lanes", ({ request }) => {
      const url = new URL(request.url);
      requests.push(url);
      return HttpResponse.json(url.searchParams.get("cursor") === null ? { items: firstPage, nextCursor: "page-2" } : { items: [target], nextCursor: null });
    }));
    renderApp(`/lanes/${target.id}`);
    expect(await screen.findByText(target.id, undefined, T)).toBeInTheDocument();
    expect(requests).toHaveLength(2);
    expect(requests.map((url) => url.searchParams.get("limit"))).toEqual(["200", "200"]);
    expect(requests[1]!.searchParams.get("cursor")).toBe("page-2");
  });

  it("shows a loading state", () => {
    const lane = testFixtures().lanes[0]!;
    server.use(http.get("*/api/v1/lanes", async () => { await delay("infinite"); return HttpResponse.json({ items: [], nextCursor: null }); }));
    const { unmount } = renderApp(`/lanes/${lane.id}`);
    expect(screen.getByText("Loading lane…")).toBeInTheDocument();
    unmount();
  });

  it("shows an empty not-found state", async () => {
    server.use(http.get("*/api/v1/lanes", () => HttpResponse.json({ items: [], nextCursor: null })));
    renderApp("/lanes/1-2");
    expect(await screen.findByText("Lane not found", undefined, T)).toBeInTheDocument();
  });

  it("shows a threshold-read error", async () => {
    const lane = testFixtures().lanes[0]!;
    server.use(problemHandler("/api/v1/alerts/rules", { ...FAILURE, instance: "/api/v1/alerts/rules", requestId: "req-rules-503" }));
    renderApp(`/lanes/${lane.id}`);
    expect(await screen.findByRole("alert", undefined, T)).toHaveTextContent("Lane thresholds: Service Unavailable");
    expect(screen.getByText("req-rules-503")).toBeInTheDocument();
    expect(screen.getByRole("navigation", { name: "Messages on this lane" })).toBeInTheDocument();
    expect(screen.getAllByRole("table", { name: /gates/ }).length).toBeGreaterThan(0);
  });

  it("keeps gates visible while thresholds are loading", async () => {
    const lane = testFixtures().lanes[0]!;
    server.use(http.get("*/api/v1/alerts/rules", async () => { await delay("infinite"); return HttpResponse.json({ rules: [], channels: [] }); }));
    const view = renderApp(`/lanes/${lane.id}`);
    expect(await screen.findByText("Loading lane thresholds…", undefined, T)).toBeInTheDocument();
    expect(screen.getAllByRole("table", { name: /gates/ }).length).toBeGreaterThan(0);
    view.unmount();
  });

  it("marks thresholds from a disabled rule as not applied", async () => {
    const fx = testFixtures();
    const body: SuccessBody<"listAlertRules"> = {
      ...fx.alertRules,
      rules: fx.alertRules.rules.map((rule) => rule.kind === "messages_delayed" ? { ...rule, enabled: false } : rule),
    };
    server.use(http.get("*/api/v1/alerts/rules", () => HttpResponse.json(body)));
    renderApp(`/lanes/${fx.lanes[0]!.id}`);
    await screen.findByRole("heading", { level: 1, name: /to/ }, T);
    const expected = new Map([
      ["Delayed after", "25m"],
      ["Stalled after", "2h"],
      ["Delay lookback", "7d"],
    ]);
    for (const [label, value] of expected) {
      const row = screen.getByText(label, { selector: "dt" }).closest(".kv__row")!;
      expect(within(row as HTMLElement).getByText(value)).toBeInTheDocument();
      expect(row).toHaveTextContent("Rule disabled; not applied");
    }
  });

  it("explains every contract cause when no status reading has a stated reason", async () => {
    const base = testFixtures().lanes[0]!;
    const lane: Lane = { ...base, onRamps: [{ ...base.onRamps[0]!, supported: true, confirmed: true, active: true, status: null }], offRamps: [] };
    server.use(http.get("*/api/v1/lanes", () => HttpResponse.json({ items: [lane], nextCursor: null })));
    renderApp(`/lanes/${lane.id}`);
    const reason = await screen.findAllByText(/remote chain may not be watched.*pair may be inactive or unconfirmed.*contracts may not have been readable/i, undefined, T);
    expect(reason.length).toBeGreaterThan(0);
  });
});

describe("Alert rules view", () => {
  it("renders configured rules, thresholds, severities, incident links, and delivery channels", async () => {
    const fx = testFixtures();
    renderApp("/alerts/rules");
    const rules = await screen.findByRole("table", { name: "Alert rules" }, T);
    expect(within(rules).getAllByRole("row")).toHaveLength(fx.alertRules.rules.length + 1);
    expect(within(rules).getByText("Messages delayed")).toBeInTheDocument();
    expect(within(rules).getAllByText("delayedAfter")).toHaveLength(2);
    expect(within(rules).getAllByRole("link", { name: "Incidents of this kind" })).toHaveLength(fx.alertRules.rules.length);
    expect(screen.getByRole("table", { name: "Alert delivery channels" })).toBeInTheDocument();
    expect(screen.getByText("Disabled")).toBeInTheDocument();
    expect(screen.getByText(/Severity is fixed by rule kind/)).toBeInTheDocument();
  });

  it("shows every configured alert threshold in the correct unit", async () => {
    const fx = testFixtures();
    renderApp("/alerts/rules");
    const table = await screen.findByRole("table", { name: "Alert rules" }, T);
    for (const rule of fx.alertRules.rules) {
      const row = within(table).getByText(humanize(rule.kind)).closest("tr")!;
      const seen = new Map<string, number>();
      for (const threshold of rule.thresholds) {
        const occurrence = seen.get(threshold.name) ?? 0;
        const item = within(row).getAllByText(threshold.name)[occurrence]!.closest("li")!;
        expect(within(item).getByText(formatDuration(threshold.seconds), { selector: "strong" })).toBeInTheDocument();
        seen.set(threshold.name, occurrence + 1);
      }
    }
  });

  it("shows the built-in severity for every rule kind", async () => {
    const expected: Record<AlertRuleKind, string[]> = {
      messages_delayed: ["Warning", "Critical"],
      executions_failed: ["Warning"],
      commit_unexecuted: ["Warning"],
      finality_stalled: ["Critical"],
      head_stalled: ["Warning"],
      lane_cursed: ["Critical"],
      lane_disabled: ["Info"],
    };
    renderApp("/alerts/rules");
    const table = await screen.findByRole("table", { name: "Alert rules" }, T);
    for (const [kind, severities] of Object.entries(expected) as [AlertRuleKind, string[]][]) {
      const row = within(table).getByText(humanize(kind)).closest("tr")!;
      const severityCell = within(row).getByText(severities[0]!).closest("td")!;
      expect([...severityCell.querySelectorAll<HTMLElement>("[data-status]")].map((node) => humanize(node.dataset.status!))).toEqual(severities);
    }
  });

  it("links every alert rule to incidents of the same kind", async () => {
    const kinds = testFixtures().alertRules.rules.map((rule) => rule.kind);
    renderApp("/alerts/rules");
    const table = await screen.findByRole("table", { name: "Alert rules" }, T);
    for (const kind of kinds) {
      const row = within(table).getByText(humanize(kind)).closest("tr")!;
      expect(within(row).getByRole("link", { name: "Incidents of this kind" })).toHaveAttribute("href", `/incidents?kind=${kind}`);
    }
  });

  it("shows a zero head-stall threshold as off", async () => {
    const fx = testFixtures();
    const body: SuccessBody<"listAlertRules"> = {
      ...fx.alertRules,
      rules: fx.alertRules.rules.map((rule) => rule.kind === "head_stalled" ? { ...rule, thresholds: [{ ...rule.thresholds[0]!, seconds: 0 }] } : rule),
    };
    server.use(http.get("*/api/v1/alerts/rules", () => HttpResponse.json(body)));
    renderApp("/alerts/rules");
    const table = await screen.findByRole("table", { name: "Alert rules" }, T);
    const row = within(table).getByText("Head stalled").closest("tr")!;
    expect(within(row).getByText("Off", { selector: "strong" })).toBeInTheDocument();
    expect(within(row).queryByText("0ms")).toBeNull();
    expect(within(row).getByText("Off for this chain")).toBeInTheDocument();
  });

  it("shows a loading state", () => {
    server.use(http.get("*/api/v1/alerts/rules", async () => { await delay("infinite"); return HttpResponse.json({ rules: [], channels: [] }); }));
    const { unmount } = renderApp("/alerts/rules");
    expect(screen.getByText("Loading alert rules…")).toBeInTheDocument();
    unmount();
  });

  it("shows empty states for rules and channels", async () => {
    const body: SuccessBody<"listAlertRules"> = { rules: [], channels: [] };
    server.use(http.get("*/api/v1/alerts/rules", () => HttpResponse.json(body)));
    renderApp("/alerts/rules");
    expect(await screen.findByText("No alert rules configured", undefined, T)).toBeInTheDocument();
    expect(screen.getByText("No delivery channels")).toBeInTheDocument();
  });

  it("shows the API error and request id", async () => {
    server.use(problemHandler("/api/v1/alerts/rules", { ...FAILURE, instance: "/api/v1/alerts/rules", requestId: "req-alerts-503" }));
    renderApp("/alerts/rules");
    expect(await screen.findByRole("alert", undefined, T)).toHaveTextContent("Alert rules: Service Unavailable");
    expect(screen.getByText("req-alerts-503")).toBeInTheDocument();
  });
});

const PRESETS: [MessagePreset, string, [string, string][]][] = [
  ["pending", "Not executed messages", [["state", "sent"], ["state", "source_finalized"], ["state", "committed"], ["state", "failed"]]],
  ["delayed", "Delayed or stalled messages", [["flag", "delayed"]]],
  ["failed", "Failed messages", [["state", "failed"]]],
];

describe.each(PRESETS)("%s message preset", (preset, heading, expected) => {
  it("writes exactly its documented filters to the URL and survives a reload", async () => {
    const first = renderApp(`/messages/${preset}`);
    expect(await screen.findByRole("heading", { level: 1, name: heading }, T)).toBeInTheDocument();
    await waitFor(() => expect([...new URLSearchParams(first.router.state.location.search).entries()]).toEqual(expected), T);
    const reloadPath = `${first.router.state.location.pathname}${first.router.state.location.search}`;
    first.unmount();
    const reloaded = renderApp(reloadPath);
    expect(await screen.findByRole("heading", { level: 1, name: heading }, T)).toBeInTheDocument();
    expect([...new URLSearchParams(reloaded.router.state.location.search).entries()]).toEqual(expected);
  });

  it("shows the empty state", async () => {
    server.use(http.get("*/api/v1/messages", () => HttpResponse.json({ items: [], nextCursor: null })));
    renderApp(`/messages/${preset}`);
    expect(await screen.findByText(MESSAGE_PRESETS[preset].emptyTitle, undefined, T)).toBeInTheDocument();
    expect(screen.getByText(MESSAGE_PRESETS[preset].emptyDescription + ".")).toBeInTheDocument();
    expect(screen.queryByText(/selected lane/)).toBeNull();
  });

  it("shows the loading state", () => {
    server.use(http.get("*/api/v1/messages", async () => { await delay("infinite"); return HttpResponse.json({ items: [], nextCursor: null }); }));
    const { unmount } = renderApp(`/messages/${preset}`);
    expect(screen.getByText("Loading messages…")).toBeInTheDocument();
    unmount();
  });

  it("shows an API error", async () => {
    server.use(problemHandler("/api/v1/messages", { ...FAILURE, instance: "/api/v1/messages", requestId: `req-${preset}-503` }));
    renderApp(`/messages/${preset}`);
    expect(await screen.findByRole("alert", undefined, T)).toHaveTextContent("Service Unavailable");
    expect(screen.getByText(`req-${preset}-503`)).toBeInTheDocument();
  });
});

describe("named message view controls", () => {
  it.each([
    ["pending", "State", "Flags"],
    ["delayed", "Flags", "State"],
    ["failed", "State", "Flags"],
  ] as const)("locks only the defining filter for %s", async (preset, locked, editable) => {
    renderApp(`/messages/${preset}`);
    await screen.findByRole("heading", { level: 1, name: MESSAGE_PRESETS[preset].title }, T);
    const lockedGroup = screen.getByRole("group", { name: locked });
    const editableGroup = screen.getByRole("group", { name: editable });
    for (const box of within(lockedGroup).getAllByRole("checkbox")) expect(box).toBeDisabled();
    for (const box of within(editableGroup).getAllByRole("checkbox")) expect(box).toBeEnabled();
    expect(lockedGroup).toHaveAccessibleDescription(new RegExp(`${locked}.*fixed by`, "i"));
    const order = screen.getByRole("combobox", { name: "Order" });
    expect(within(order).getByRole("option", { name: "Recently updated first" })).toBeDisabled();
    expect(order).toHaveAccessibleDescription(/unavailable because it takes no filters.*named view always has a fixed filter/i);
  });

  it.each([
    ["pending", [["sourceSelector", "5009297550715157269"], ["cursor", "page-1"], ["flag", "reorged"], ["state", "sent"], ["state", "source_finalized"], ["state", "committed"], ["state", "failed"]]],
    ["delayed", [["sourceSelector", "5009297550715157269"], ["cursor", "page-1"], ["state", "executed"], ["flag", "delayed"]]],
    ["failed", [["sourceSelector", "5009297550715157269"], ["cursor", "page-1"], ["flag", "reorged"], ["state", "failed"]]],
  ] as [MessagePreset, [string, string][]][])("preserves unrelated URL filters and paging for %s", async (preset, expected) => {
    const requested: URL[] = [];
    server.use(http.get("*/api/v1/messages", ({ request }) => {
      requested.push(new URL(request.url));
      return HttpResponse.json({ items: [], nextCursor: null });
    }));
    const path = `/messages/${preset}?sourceSelector=5009297550715157269&sort=updatedAt_desc&cursor=page-1&state=executed&flag=reorged`;
    const { router } = renderApp(path);
    await screen.findByRole("heading", { level: 1, name: MESSAGE_PRESETS[preset].title }, T);
    await waitFor(() => expect([...new URLSearchParams(router.state.location.search).entries()]).toEqual(expected), T);
    await waitFor(() => expect(requested.some((url) => url.searchParams.get("sort") === "sentAt_desc")).toBe(true), T);
    const requestParams = requested.findLast((url) => url.searchParams.get("sort") === "sentAt_desc")!.searchParams;
    expect(requestParams.get("sourceSelector")).toBe("5009297550715157269");
    expect(requestParams.get("cursor")).toBe("page-1");
    expect(requestParams.getAll("state")).toEqual(expected.filter(([name]) => name === "state").map(([, value]) => value));
    expect(requestParams.getAll("flag")).toEqual(expected.filter(([name]) => name === "flag").map(([, value]) => value));
    expect(requestParams.get("sort")).toBe("sentAt_desc");
  });

  it("keeps order and lane changes in the not-executed view address", async () => {
    const user = userEvent.setup();
    const { router } = renderApp("/messages/pending");
    await screen.findByRole("table", { name: "Messages" }, T);
    await user.selectOptions(screen.getByRole("combobox", { name: "Order" }), "sentAt_asc");
    await user.selectOptions(screen.getByRole("combobox", { name: "Source" }), "5009297550715157269");
    await waitFor(() => {
      const params = new URLSearchParams(router.state.location.search);
      expect(params.get("sort")).toBe("sentAt_asc");
      expect(params.get("sourceSelector")).toBe("5009297550715157269");
      expect(params.getAll("state")).toEqual(["sent", "source_finalized", "committed", "failed"]);
    }, T);
  });

  it("replaces an incompatible recent-updates order with the named view default", async () => {
    const { router } = renderApp("/");
    await router.navigate("/messages/pending?sort=updatedAt_desc");
    await screen.findByRole("heading", { level: 1, name: "Not executed messages" }, T);
    await waitFor(() => expect(router.state.location.search).toBe("?state=sent&state=source_finalized&state=committed&state=failed"), T);
    expect(within(screen.getByRole("combobox", { name: "Order" })).getByRole("option", { name: "Recently updated first" })).toBeDisabled();
    await router.navigate(-1);
    await waitFor(() => expect(router.state.location.pathname).toBe("/"), T);
  });

  it("names the empty view and mentions a lane only when one is selected", async () => {
    server.use(http.get("*/api/v1/messages", () => HttpResponse.json({ items: [], nextCursor: null })));
    renderApp("/messages/failed?sourceSelector=5009297550715157269");
    expect(await screen.findByText("No failed messages", undefined, T)).toBeInTheDocument();
    expect(screen.getByText(/No messages with an unresolved failed execution were found on the selected lane/)).toBeInTheDocument();
  });
});

describe("preset navigation history", () => {
  it("returns to the overview with the back button after opening Not executed", async () => {
    const { router } = renderApp("/");
    const main = await screen.findByRole("main");
    await waitFor(() => expect(within(main).getByText("Not executed").closest(".headline__item")?.querySelector("a")).not.toBeNull(), T);
    const pending = within(main).getByText("Not executed").closest(".headline__item")!.querySelector("a")!;
    await router.navigate(pending.getAttribute("href")!);
    await waitFor(() => expect(router.state.location.pathname).toBe("/messages/pending"), T);
    await router.navigate(-1);
    await waitFor(() => expect(router.state.location.pathname).toBe("/"), T);
  });
});
