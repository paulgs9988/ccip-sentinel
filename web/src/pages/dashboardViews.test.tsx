import { screen, waitFor, within } from "@testing-library/react";
import { delay, http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";
import type { MessagePreset } from "./MessagePresetPage";
import type { Problem, SuccessBody } from "../api/types";
import { appRoutes } from "../app/routes";
import { problemHandler } from "../mocks/handlers";
import { server, testFixtures } from "../mocks/server";
import { renderApp } from "../test/render";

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
});

describe("Lanes view", () => {
  it("renders every lane from the mock API with versions, health, and counts", async () => {
    const fx = testFixtures();
    renderApp("/lanes");
    const table = await screen.findByRole("table", { name: "Lanes" }, T);
    await waitFor(() => expect(within(table).getAllByRole("row")).toHaveLength(fx.lanes.length + 1), T);
    expect(within(table).getAllByText("Contract health")).toHaveLength(1);
    expect(table.querySelectorAll("[data-lane-health]")).toHaveLength(fx.lanes.length);
    expect(within(table).getAllByText(/CCIP (1\.6|2\.0)/).length).toBeGreaterThan(0);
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
  it("renders gates, their meanings and read times, thresholds, and message links", async () => {
    const fx = testFixtures();
    const lane = fx.lanes.find((l) => [...l.onRamps, ...l.offRamps].some((r) => r.status?.gates.routerCursed === null && r.status?.unknownReason))!;
    renderApp(`/lanes/${lane.id}`);
    expect(await screen.findByRole("heading", { level: 1, name: /to/ }, T)).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Thresholds in effect" })).toBeInTheDocument();
    expect(screen.getAllByText("The contract consulted by the Router must not report a global curse.").length).toBeGreaterThan(0);
    expect(screen.getByText(lane.onRamps[0]!.status!.unknownReason!)).toBeInTheDocument();
    expect(screen.getAllByText("Unknown").length).toBeGreaterThan(0);
    expect(document.querySelectorAll('time[title$="UTC"]').length).toBeGreaterThan(0);
    const messageNav = screen.getByRole("navigation", { name: "Messages on this lane" });
    expect(within(messageNav).getByRole("link", { name: "All" })).toHaveAttribute("href", `/messages?sourceSelector=${lane.source.selector}&destSelector=${lane.dest.selector}`);
    expect(within(messageNav).getByRole("link", { name: "Pending" }).getAttribute("href")).toContain("state=failed");
    expect(within(messageNav).getByRole("link", { name: "Delayed or stalled" }).getAttribute("href")).toContain("flag=delayed");
    expect(within(messageNav).getByRole("link", { name: "Failed" }).getAttribute("href")).toContain("state=failed");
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
  ["pending", "Pending messages", [["state", "sent"], ["state", "source_finalized"], ["state", "committed"], ["state", "failed"]]],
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
    expect(await screen.findByText("No messages match these filters", undefined, T)).toBeInTheDocument();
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

describe("preset navigation history", () => {
  it("returns to the overview with the back button after opening Pending", async () => {
    const { router } = renderApp("/");
    const main = await screen.findByRole("main");
    await waitFor(() => expect(within(main).getByText("Pending").closest(".headline__item")?.querySelector("a")).not.toBeNull(), T);
    const pending = within(main).getByText("Pending").closest(".headline__item")!.querySelector("a")!;
    await router.navigate(pending.getAttribute("href")!);
    await waitFor(() => expect(router.state.location.pathname).toBe("/messages/pending"), T);
    await router.navigate(-1);
    await waitFor(() => expect(router.state.location.pathname).toBe("/"), T);
  });
});
