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

  it("builds a timeline of ARCHITECTURE.md 23.4 that agrees with the summary", () => {
    const fx = generateFixtures();
    for (const m of fx.messages) {
      const d = messageDetail(m);
      const kinds = d.timeline.map((t) => t.kind);
      if (m.summary.send) expect(kinds.slice(0, 2)).toEqual(["send", "source_finality"]);
      else expect(kinds).not.toContain("send");
      expect(kinds.includes("verification")).toBe(m.summary.version === "2.0");
      if (m.summary.version === "1.6") expect(kinds.includes("commit")).toBe(m.summary.commit !== null);
      const attempts = d.timeline.filter((t) => t.kind === "execution");
      expect(attempts).toHaveLength(m.summary.attempts);
      if (m.summary.state === "executed") expect(attempts.at(-1)?.status).toBe("done");
      if (m.summary.state === "failed") expect(attempts.at(-1)?.status).toBe("failed");
      for (const t of d.timeline) {
        if (t.kind === "verification") expect([t.status, t.provenance]).toEqual(["not_observable", null]);
        else expect(t.provenance).toBe(t.kind === "source_finality" ? "inferred" : "observed");
      }
      expect(d.events.every((e) => e.canonical === (m.summary.state !== "orphaned"))).toBe(true);
      expect(m.summary.stateProvenance).toBe(m.summary.state === "source_finalized" ? "inferred" : "observed");
    }
  });

  it("flags lateness only for messages the rule could assess", () => {
    const fx = generateFixtures();
    for (const { summary } of fx.messages) {
      if (summary.flags.includes("delayed") || summary.flags.includes("stalled")) expect(summary.assessment.reason).toBe("assessed");
    }
    expect(fx.messages.some((m) => m.summary.flags.includes("delayed"))).toBe(true);
    expect(fx.messages.some((m) => m.summary.assessment.reason === "send_not_observed")).toBe(true);
    expect(fx.messages.some((m) => m.summary.assessment.reason === "destination_not_indexed")).toBe(true);
  });
});
