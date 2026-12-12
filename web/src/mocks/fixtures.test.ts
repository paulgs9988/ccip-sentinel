import { describe, expect, it } from "vitest";
import { MESSAGE_STATES } from "../api/types";
import { assessMessage, generateFixtures, laneCounts, messageDetail, type AssessInput, type MockMessage } from "./fixtures";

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
      // Entries of rows a reorganisation replaced come before the canonical ones of their kind.
      const kinds = d.timeline.filter((t) => t.canonical !== false || m.summary.state === "orphaned").map((t) => t.kind);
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
        // Source finality and verification are not event rows: neither canonical nor final applies (ARCHITECTURE.md 23.4).
        if (t.kind === "source_finality" || t.kind === "verification") expect([t.canonical, t.final]).toEqual([null, null]);
        else expect(typeof t.canonical).toBe("boolean");
      }
      if (m.summary.state === "orphaned") expect(d.events.every((e) => !e.canonical)).toBe(true);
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

  it("gives every committed message a canonical commit that covers it", () => {
    const fx = generateFixtures();
    const committed = fx.messages.filter((m) => m.summary.state === "committed");
    expect(committed.length).toBeGreaterThan(0);
    for (const m of committed) {
      const d = messageDetail(m);
      expect(m.summary.commit).not.toBeNull();
      const roots = d.timeline.filter((t) => t.kind === "commit" && t.canonical === true && t.commit);
      expect(roots.length).toBeGreaterThan(0);
      const seq = m.summary.sequenceNumber!;
      expect(roots.some((t) => t.commit!.minSeqNr <= seq && seq <= t.commit!.maxSeqNr)).toBe(true);
      expect(d.events.some((e) => e.eventName === "CommitReportAccepted" && e.canonical)).toBe(true);
    }
  });

  it("flags reorged exactly when some event row of the message is not canonical", () => {
    const fx = generateFixtures();
    let reorgedButLive = 0;
    for (const m of fx.messages) {
      const d = messageDetail(m);
      expect(m.summary.flags.includes("reorged")).toBe(d.events.some((e) => !e.canonical));
      if (m.summary.flags.includes("reorged") && m.summary.state !== "orphaned") reorgedButLive += 1;
    }
    expect(reorgedButLive).toBeGreaterThan(0);
  });
});

describe("the mock's lateness assessment (ARCHITECTURE.md 25.1)", () => {
  const T0 = Date.UTC(2026, 0, 15, 12, 0, 0);
  const s = (n: number) => n * 1000;
  const iso = (ms: number) => new Date(ms).toISOString().replace(".000Z", "Z");
  const liveView = {
    indexed: true,
    status: "live" as const,
    seenUntil: iso(T0 + s(3_600)),
    seenAt: iso(T0 + s(3_600)),
    liveFrom: iso(T0 - s(86_400)),
    coverageFrom: iso(T0 - s(86_400)),
    catchingUp: false,
    incomplete: false,
  };
  const base: AssessInput = {
    state: "source_finalized",
    version: "2.0",
    sentAt: T0,
    ready: true,
    readyHeadTime: T0 + s(60),
    readyObservedAt: T0 + s(62),
    readyWitnessed: true,
    view: liveView,
    delayedAfterSeconds: 900,
    stalledAfterSeconds: 7_200,
    committedAt: null,
    manualExecutionThresholdSeconds: null,
    reorged: false,
  };

  // Each row satisfies the conditions of every reason after it, so only the order decides (core.AssessmentReasons).
  it.each<[string, Partial<AssessInput>]>([
    ["executed", { state: "executed", sentAt: null, ready: false, view: null }],
    ["orphaned", { state: "orphaned", sentAt: null, ready: false, view: null }],
    ["send_not_observed", { sentAt: null, ready: false, view: null }],
    ["not_ready", { ready: false, readyHeadTime: null, readyObservedAt: null, view: null }],
    ["destination_not_indexed", { view: null }],
    ["destination_not_live", { view: { ...liveView, status: "degraded", incomplete: true, liveFrom: null, coverageFrom: null } }],
    ["destination_not_live", { view: { ...liveView, seenAt: null, incomplete: true } }],
    ["destination_incomplete", { view: { ...liveView, incomplete: true, liveFrom: null, coverageFrom: null } }],
    ["before_coverage", { view: { ...liveView, liveFrom: iso(T0 + s(1)), coverageFrom: iso(T0 + s(1)) } }],
    ["before_coverage", { view: { ...liveView, liveFrom: null, coverageFrom: null } }],
    ["destination_catching_up", { view: { ...liveView, coverageFrom: iso(T0 + s(1)), catchingUp: true } }],
    ["destination_catching_up", { view: { ...liveView, coverageFrom: null } }],
    ["assessed", {}],
  ])("gives %s first", (reason, change) => {
    const out = assessMessage({ ...base, ...change });
    expect(out.reason).toBe(reason);
    expect(out.base !== null).toBe(reason === "assessed");
  });

  it.each<[string, number, number, boolean]>([
    ["both clocks past the threshold", 900, 900, true],
    ["only the chain clock past it", 900, 899, false],
    ["only the service clock past it", 899, 900, false],
    ["neither", 899, 899, false],
  ])("flags delayed only when both clocks agree: %s", (_name, chainSeconds, serviceSeconds, delayed) => {
    const readyHead = T0 + s(60);
    const readyObserved = T0 + s(62);
    const view = { ...liveView, seenUntil: iso(readyHead + s(chainSeconds)), seenAt: iso(readyObserved + s(serviceSeconds)) };
    const out = assessMessage({ ...base, readyHeadTime: readyHead, readyObservedAt: readyObserved, view });
    expect(out.flags.includes("delayed")).toBe(delayed);
    expect(out.flags.includes("stalled")).toBe(false);
  });

  it("flags stalled on both clocks as well, and keeps the base an upper bound when not witnessed", () => {
    const view = { ...liveView, seenUntil: iso(T0 + s(60 + 7_200)), seenAt: iso(T0 + s(62 + 7_200)) };
    const out = assessMessage({ ...base, view, readyWitnessed: false });
    expect(out.flags).toEqual(["delayed", "stalled"]);
    expect(out.baseWitnessed).toBe(false);
    expect(out.base).toBe(T0 + s(60));
  });

  it.each<[string, Partial<AssessInput>, boolean]>([
    ["a failed 1.6 message", { state: "failed", version: "1.6" }, true],
    ["a failed 2.0 message", { state: "failed", version: "2.0" }, true],
    ["a committed 2.0 message", { state: "committed", version: "2.0", committedAt: T0, manualExecutionThresholdSeconds: 60 }, false],
    ["a committed 1.6 message past the threshold", { state: "committed", version: "1.6", committedAt: T0 + s(3_600 - 61), manualExecutionThresholdSeconds: 60 }, true],
    ["a committed 1.6 message exactly at the threshold", { state: "committed", version: "1.6", committedAt: T0 + s(3_600 - 60), manualExecutionThresholdSeconds: 60 }, false],
    ["a committed 1.6 message with an unknown threshold", { state: "committed", version: "1.6", committedAt: T0, manualExecutionThresholdSeconds: null }, false],
    ["a 1.6 message not yet committed", { state: "source_finalized", version: "1.6", committedAt: null, manualExecutionThresholdSeconds: 60 }, false],
  ])("decides manual execution eligibility for %s", (_name, change, eligible) => {
    expect(assessMessage({ ...base, ...change }).flags.includes("manual_execution_eligible")).toBe(eligible);
  });

  it("adds reorged from the stored mark, whatever the reason", () => {
    expect(assessMessage({ ...base, state: "executed", reorged: true }).flags).toEqual(["reorged"]);
  });
});

describe("the mock's lane figures (ARCHITECTURE.md 28.4)", () => {
  it("counts by orderingTime and takes the end-to-end percentiles from executions within the window", () => {
    const fx = generateFixtures();
    const lane = fx.lanes[0]!;
    const template = fx.messages.find((m) => m.summary.laneId === lane.id)!;
    const windowSeconds = 3_600;
    const from = fx.now - windowSeconds * 1000;
    const msg = (state: MockMessage["summary"]["state"], sentAt: number, executedAt: number | null): MockMessage => ({
      ...template,
      summary: { ...template.summary, state, flags: [] },
      times: { sentAt, readyHeadTime: sentAt, readyWitnessed: true, committedAt: sentAt, executedAt, orderingTime: sentAt },
    });
    const messages = [
      // Sent before the window, executed at its first instant: in the percentiles only.
      msg("executed", from - 600_000, from),
      // Sent and executed before the window: in neither.
      msg("executed", from - 900_000, from - 1),
      // Sent at the first instant of the window and not executed: in the counts only.
      msg("committed", from, null),
      // Sent and executed within the window: in both.
      msg("executed", from + 1_000, from + 31_000),
    ];
    const counts = laneCounts(lane, messages, fx.views, fx.now, windowSeconds);
    expect(counts.messages).toBe(2);
    expect(counts.notExecuted).toBe(1);
    // Samples 600 s and 30 s: nearest rank gives 30 s for the median and 600 s for the 95th percentile.
    expect(counts.endToEnd).toEqual({ p50: 30, p95: 600 });
  });

  it("has no percentiles when nothing was executed within the window, whatever was sent in it", () => {
    const fx = generateFixtures();
    const lane = fx.lanes[0]!;
    const template = fx.messages.find((m) => m.summary.laneId === lane.id)!;
    const from = fx.now - 3_600_000;
    const sent: MockMessage = {
      ...template,
      summary: { ...template.summary, state: "sent", flags: [] },
      times: { sentAt: from + 5_000, readyHeadTime: null, readyWitnessed: false, committedAt: null, executedAt: null, orderingTime: from + 5_000 },
    };
    const counts = laneCounts(lane, [sent], fx.views, fx.now, 3_600);
    expect(counts.messages).toBe(1);
    expect(counts.endToEnd).toBeNull();
  });
});
