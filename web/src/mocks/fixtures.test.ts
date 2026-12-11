import { describe, expect, it } from "vitest";
import { MESSAGE_STATES } from "../api/types";
import { generateFixtures, messageDetail } from "./fixtures";

describe("fixture generator", () => {
  it("is deterministic for a seed and clock", () => {
    const a = generateFixtures({ seed: 7, now: Date.UTC(2026, 0, 1) });
    const b = generateFixtures({ seed: 7, now: Date.UTC(2026, 0, 1) });
    expect(JSON.stringify(a)).toBe(JSON.stringify(b));
    const c = generateFixtures({ seed: 8, now: Date.UTC(2026, 0, 1) });
    expect(JSON.stringify(c)).not.toBe(JSON.stringify(a));
  });

  it("covers every message state, several chains and lanes, reorgs, incidents and a degraded provider", () => {
    const fx = generateFixtures();
    expect(fx.messages.length).toBeGreaterThanOrEqual(300);
    for (const state of MESSAGE_STATES) {
      expect(fx.messages.filter((m) => m.summary.state === state).length).toBeGreaterThan(0);
    }
    expect(fx.chains.length).toBeGreaterThanOrEqual(4);
    expect(fx.lanes.length).toBeGreaterThanOrEqual(4);
    expect(fx.reorgs.some((r) => r.beyondFinality && !r.ancestor)).toBe(true);
    expect(fx.incidents.some((i) => i.status === "open")).toBe(true);
    expect(fx.incidents.some((i) => i.status === "resolved")).toBe(true);
    expect(fx.providers.some((p) => p.state !== "healthy")).toBe(true);
    expect(new Set(fx.chains.map((c) => c.dataSource))).toEqual(new Set(["live", "simulated"]));
  });

  it("can label everything as one data source", () => {
    const fx = generateFixtures({ dataSource: "simulated" });
    expect(fx.chains.every((c) => c.dataSource === "simulated")).toBe(true);
    expect(fx.lanes.every((l) => l.dataSource === "simulated")).toBe(true);
    expect(fx.messages.every((m) => m.summary.dataSource === "simulated")).toBe(true);
    expect(fx.incidents.every((i) => i.dataSource === "simulated")).toBe(true);
    expect(fx.reorgs.every((r) => r.dataSource === "simulated")).toBe(true);
  });

  it("builds a four-stage timeline whose state matches the summary", () => {
    const fx = generateFixtures();
    for (const m of fx.messages.slice(0, 40)) {
      const d = messageDetail(m);
      expect(d.timeline.map((t) => t.stage)).toEqual(["sent", "source_finalized", "committed", "executed"]);
      const executed = d.timeline[3]!;
      if (m.summary.state === "executed") expect(executed.status).toBe("done");
      if (m.summary.state === "failed") expect(executed.status).toBe("failed");
      expect(d.timeline.every((t) => t.provenance === "observed" || t.provenance === "inferred")).toBe(true);
    }
  });
});
