import { humanize } from "./format";
import type { Tone } from "./Badge";
import type {
  Chain,
  IncidentStatus,
  MessageState,
  Provider,
  ReconciliationOutcome,
  Severity,
  SyncStream,
  TimelineStatus,
} from "../api/types";

const GLYPH: Record<Tone, string> = { ok: "✓", warn: "!", crit: "✕", neutral: "–", info: "i" };

// One record per API enum, so a value added to the API description fails the type check here.
const CHAIN_STATUS: Record<Chain["status"], Tone> = { live: "ok", syncing: "info", degraded: "warn", halted: "crit", unknown: "neutral" };
const PROVIDER_STATE: Record<Provider["state"], Tone> = {
  healthy: "ok",
  degraded: "warn",
  rate_limited: "warn",
  circuit_open: "crit",
  unknown: "neutral",
};
const CIRCUIT: Record<Provider["circuit"], Tone> = { closed: "ok", half_open: "warn", open: "crit" };
const SYNC_STATUS: Record<SyncStream["status"], Tone> = { active: "info", complete: "ok", halted: "crit" };
const MESSAGE_STATE: Record<MessageState, Tone> = {
  sent: "neutral",
  source_finalized: "info",
  committed: "info",
  executed: "ok",
  failed: "crit",
  orphaned: "neutral",
};
const SEVERITY: Record<Severity, Tone> = { info: "info", warning: "warn", critical: "crit" };
const INCIDENT_STATUS: Record<IncidentStatus, Tone> = { open: "crit", resolved: "ok" };
const TIMELINE_STATUS: Record<TimelineStatus, Tone> = { done: "ok", pending: "warn", failed: "crit", not_observable: "neutral" };
export const OUTCOME_TONE: Record<ReconciliationOutcome, Tone> = { match: "ok", repaired: "warn", inconclusive: "info" };

const TONES: Record<string, Tone> = {
  ...CHAIN_STATUS,
  ...PROVIDER_STATE,
  ...CIRCUIT,
  ...SYNC_STATUS,
  ...MESSAGE_STATE,
  ...SEVERITY,
  ...INCIDENT_STATUS,
  ...TIMELINE_STATUS,
};

export function toneOf(value: string): Tone {
  return TONES[value] ?? "neutral";
}

/** A state shown as icon plus words, never colour alone. */
export function StatusPill({ value, label, tone }: { value: string; label?: string; tone?: Tone }) {
  const t = tone ?? toneOf(value);
  return (
    <span className={`pill pill--${t}`} data-status={value}>
      <span className="pill__glyph" aria-hidden="true">
        {GLYPH[t]}
      </span>
      {label ?? humanize(value)}
    </span>
  );
}
