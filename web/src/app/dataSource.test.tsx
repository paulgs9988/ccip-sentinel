import { screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { DataSource } from "../api/types";
import { server, testFixtures, testHandlers } from "../mocks/server";
import { renderApp } from "../test/render";
import { appRoutes } from "./routes";

/** Fills route parameters from the fixtures; fails loudly when a new parameter appears. */
function pathFor(routePath: string, source: DataSource): string {
  const fx = testFixtures({ dataSource: source });
  const values: Record<string, string> = {
    chainSelector: fx.chains[0]!.selector,
    incidentId: fx.incidents[0]!.id,
    messageId: fx.messages[0]!.summary.messageId,
    laneId: fx.lanes[0]!.id,
  };
  return `/${routePath.replace(/:(\w+)/g, (_, name: string) => {
    const v = values[name];
    if (!v) throw new Error(`Add a sample value for route parameter :${name}`);
    return v;
  })}`;
}

async function settled() {
  await waitFor(() => expect(screen.queryAllByRole("status").filter((el) => el.classList.contains("state--loading"))).toHaveLength(0), {
    timeout: 4_000,
  });
}

describe.each(["simulated", "live"] as const)("every chain-data view labels %s entities", (source) => {
  it.each(appRoutes.filter((r) => r.chainData !== false).map((r) => [r.path || "(overview)", r] as const))("%s", async (_label, route) => {
    server.use(...testHandlers({ dataSource: source }));
    const { container } = renderApp(pathFor(route.path, source));
    await waitFor(() => expect(container.querySelectorAll("[data-entity]").length).toBeGreaterThan(0), { timeout: 4_000 });
    await settled();

    const entities = Array.from(container.querySelectorAll<HTMLElement>("[data-entity]"));
    expect(entities.length).toBeGreaterThan(0);
    for (const el of entities) {
      const badges = el.querySelectorAll("[data-source-badge]");
      expect(badges.length, `entity ${el.dataset.entity} "${el.textContent}" has no data-source badge`).toBeGreaterThan(0);
      // A chain the service does not index has no data source of its own (api/openapi.yaml ChainRef).
      for (const b of Array.from(badges)) {
        const owner = b.closest("[data-entity]")!;
        const expected = owner.querySelector(':scope > .entity__name > [data-chain-indexed="false"]') ? "unknown" : source;
        expect(b.getAttribute("data-source-badge")).toBe(expected);
      }
    }
    const other = source === "live" ? "simulated" : "live";
    expect(container.querySelector(`[data-source-badge="${other}"]`)).toBeNull();
    // The banner states the mode, and the mock marker is present and distinct from both badges.
    expect(container.querySelector(`[data-mode="${source}"]`)).not.toBeNull();
    const marker = container.querySelector("[data-mock-marker]");
    expect(marker).not.toBeNull();
    expect(marker?.hasAttribute("data-source-badge")).toBe(false);
  });
});

describe("detail views", () => {
  it("shows provenance on every observable timeline entry of a message", async () => {
    const fx = testFixtures();
    const m = fx.messages.find((x) => x.summary.state === "committed")!;
    const { container } = renderApp(`/messages/${m.summary.messageId}`);
    const timeline = await screen.findByRole("list", { name: "Message lifecycle" }, { timeout: 4_000 });
    const entries = within(timeline).getAllByRole("listitem");
    expect(entries).toHaveLength(m.detail.timeline.length);
    m.detail.timeline.forEach((t, i) => {
      const badge = entries[i]!.querySelector("[data-provenance-badge]");
      if (t.provenance) expect(badge).toHaveAttribute("data-provenance-badge", t.provenance);
      else expect(within(entries[i]!).getByText("Not observable")).toBeInTheDocument();
    });
    expect(container.querySelector('[data-provenance-badge="inferred"]')).not.toBeNull();
  });
});
