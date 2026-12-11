import { humanize } from "./format";
import type { Tone } from "./Badge";

const GLYPH: Record<Tone, string> = { ok: "✓", warn: "!", crit: "✕", neutral: "–", info: "i" };

const TONES: Record<string, Tone> = {
  // chain status
  live: "ok",
  syncing: "info",
  degraded: "warn",
  halted: "crit",
  unknown: "neutral",
  // provider state and circuit
  healthy: "ok",
  rate_limited: "warn",
  circuit_open: "crit",
  closed: "ok",
  half_open: "warn",
  open: "crit",
  // sync stream status
  active: "info",
  complete: "ok",
  // message state
  sent: "neutral",
  source_finalized: "info",
  committed: "info",
  executed: "ok",
  failed: "crit",
  // incident severity
  info: "info",
  warning: "warn",
  critical: "crit",
  // incident status
  resolved: "ok",
  // timeline status
  done: "ok",
  pending: "warn",
  expected: "neutral",
  skipped: "neutral",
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
