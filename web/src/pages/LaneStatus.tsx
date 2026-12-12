import type { Lane, Ramp } from "../api/types";
import { ProvenanceBadge, Tag, type Tone } from "../ui/Badge";
import { CopyableHash } from "../ui/Hash";
import { RelativeTime } from "../ui/RelativeTime";
import { formatInt } from "../ui/format";

type SideStatus = NonNullable<Ramp["status"]>;

/** The overall reading of a lane, worst first: a lane never looks healthy when a gate is closed or could not be read. */
export type LaneHealth = "cursed" | "disabled" | "unknown" | "not_read" | "open";

const HEALTH_TEXT: Record<LaneHealth, { label: string; tone: Tone }> = {
  cursed: { label: "Cursed", tone: "crit" },
  disabled: { label: "Disabled", tone: "crit" },
  unknown: { label: "Status unknown", tone: "warn" },
  not_read: { label: "Status not read", tone: "neutral" },
  open: { label: "Enabled, not cursed", tone: "ok" },
};

function watched(lane: Lane): SideStatus[] {
  return [...lane.onRamps, ...lane.offRamps].flatMap((r) => (r.status ? [r.status] : []));
}

/**
 * Combines the conclusions of rule lane-status/v1 (ARCHITECTURE.md 21.3) over every watched ramp of the lane. A lane is
 * open only when every watched side is enabled and not cursed, and at least one side was read.
 */
export function laneHealth(lane: Lane): LaneHealth {
  const sides = watched(lane);
  if (sides.some((s) => s.cursed === "cursed")) return "cursed";
  if (sides.some((s) => s.enabled === "disabled")) return "disabled";
  if (sides.some((s) => s.cursed === "unknown" || s.enabled === "unknown")) return "unknown";
  if (sides.length === 0) return "not_read";
  return "open";
}

function gateText(v: boolean | null, yes: string, no: string): string {
  return v === null ? "unknown" : v ? yes : no;
}

/** What a ramp is, and why it may not be read. */
function rampMarks(r: Ramp) {
  return (
    <>
      {!r.supported ? <Tag tone="warn">Unsupported: {(r.unsupportedReason ?? "unknown reason").replaceAll("_", " ")}</Tag> : null}
      {!r.confirmed ? <Tag tone="info">Not confirmed yet</Tag> : null}
      {!r.active ? <Tag tone="neutral">No longer named by the Router</Tag> : null}
    </>
  );
}

function SideDetail({ s, role }: { s: SideStatus; role: "OnRamp" | "OffRamp" }) {
  const g = s.gates;
  return (
    <div className="lane-side__status">
      <span className="cluster">
        <Tag tone={s.enabled === "enabled" ? "ok" : s.enabled === "disabled" ? "crit" : "warn"}>{s.enabled === "unknown" ? "Enabled: unknown" : s.enabled === "enabled" ? "Enabled" : "Disabled"}</Tag>
        <Tag tone={s.cursed === "not_cursed" ? "ok" : s.cursed === "cursed" ? "crit" : "warn"}>{s.cursed === "unknown" ? "Curse: unknown" : s.cursed === "cursed" ? "Cursed" : "Not cursed"}</Tag>
        <ProvenanceBadge provenance={s.provenance} rule={s.rule} />
        <code className="code">{s.rule}</code>
      </span>
      {s.unknownReason ? <p className="small">Unknown because {s.unknownReason}</p> : null}
      <p className="muted small">
        Gates: ramp {gateText(g.enabled, "enabled", "disabled")}
        {role === "OnRamp" ? `, FeeQuoter ${gateText(g.feeQuoterEnabled, "enabled", "disabled")}` : ""}, remote chain {gateText(g.cursed, "cursed", "not cursed")}, global{" "}
        {gateText(g.globallyCursed, "cursed", "not cursed")}, Router&rsquo;s curse contract {gateText(g.routerCursed, "cursed", "not cursed")}.
        {s.blockNumber !== null ? (
          <>
            {" "}
            Read at block <span className="num">{formatInt(s.blockNumber)}</span>
            {s.checkedAt ? (
              <>
                , <RelativeTime iso={s.checkedAt} />
              </>
            ) : null}
            .
          </>
        ) : (
          " Never read."
        )}
      </p>
    </div>
  );
}

function RampRow({ r, role }: { r: Ramp; role: "OnRamp" | "OffRamp" }) {
  return (
    <li className="lane-side" data-ramp-role={role}>
      <span className="cluster">
        <strong>{role}</strong>
        <CopyableHash value={r.address} label={`${role} address`} />
        <span className="muted small">{r.typeAndVersion ?? "type and version unreadable"}</span>
        {rampMarks(r)}
      </span>
      {r.status ? <SideDetail s={r.status} role={role} /> : <p className="muted small">Status not read for this ramp.</p>}
    </li>
  );
}

/** The status of a lane's ramps, as one expandable row (ARCHITECTURE.md 21.3, 28.4). */
export function LaneStatusCell({ lane }: { lane: Lane }) {
  const health = laneHealth(lane);
  const t = HEALTH_TEXT[health];
  return (
    <details className="rule lane-status" data-lane-health={health}>
      <summary>
        <Tag tone={t.tone}>{t.label}</Tag>
      </summary>
      <ul className="plain-list">
        {lane.onRamps.map((r) => (
          <RampRow key={`on-${r.address}`} r={r} role="OnRamp" />
        ))}
        {lane.offRamps.map((r) => (
          <RampRow key={`off-${r.address}`} r={r} role="OffRamp" />
        ))}
        {lane.onRamps.length + lane.offRamps.length === 0 ? <li className="muted small">No ramp of this lane is known.</li> : null}
      </ul>
    </details>
  );
}
