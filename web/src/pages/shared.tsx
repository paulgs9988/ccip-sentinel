import { useState } from "react";
import type { AssessmentReason, Chain, FinalityPolicy } from "../api/types";
import { formatInt } from "../ui/format";

/** "Finalized tag", "Finalized tag − 10 blocks" or "128 confirmations". */
export function finalityLabel(f: FinalityPolicy): string {
  if (f.mode === "depth") return `${formatInt(f.depth)} confirmations`;
  return f.tagOffset ? `Finalized tag − ${formatInt(f.tagOffset)} blocks` : "Finalized tag";
}

export function FinalityPolicyText({ finality }: { finality: FinalityPolicy }) {
  return (
    <span className="stack-tight">
      <span>{finalityLabel(finality)}</span>
      <span className="muted small">{finality.source ? `Source: ${finality.source}` : "Source not reported"}</span>
    </span>
  );
}

const MAX_SAMPLES = 30;

/**
 * Ingest lag samples per chain, collected from each refresh while the view is
 * open. The API has no lag history, so the series starts empty.
 */
export function useLagHistory(chains: Chain[] | undefined, updatedAt: number): Record<string, number[]> {
  const [hist, setHist] = useState<{ at: number; series: Record<string, number[]> }>({ at: 0, series: {} });
  if (chains && updatedAt !== hist.at) {
    const series: Record<string, number[]> = {};
    for (const c of chains) {
      if (c.ingest === null) continue;
      series[c.selector] = [...(hist.series[c.selector] ?? []), c.ingest.lagBlocks].slice(-MAX_SAMPLES);
    }
    setHist({ at: updatedAt, series });
  }
  return hist.series;
}

/** Why a message could not be judged for lateness, in words (core.AssessmentReason, ARCHITECTURE.md 25.1). */
export const REASON_TEXT: Record<AssessmentReason, string> = {
  executed: "executed",
  orphaned: "orphaned by a reorganisation",
  send_not_observed: "the send was not observed",
  not_ready: "not yet ready on the source chain",
  destination_not_indexed: "the destination chain is not indexed",
  destination_not_live: "the destination chain is not live",
  destination_incomplete: "the record of executions on the destination has a known hole",
  before_coverage: "sent before the destination's coverage began",
  destination_catching_up: "the destination is still catching up",
  assessed: "assessed",
};

/** The assessment of a message in words: whether it could be judged, and if not, why. */
export function assessmentText(reason: AssessmentReason): string {
  return reason === "assessed" ? "Assessed" : `Not assessed: ${REASON_TEXT[reason]}`;
}
