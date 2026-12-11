import { useId, useState } from "react";

/**
 * A single-series trend line. Decorative detail beside a number, so it has an
 * accessible summary rather than its own axes.
 */
export function Sparkline({
  values,
  label,
  width = 96,
  height = 24,
  format = (n: number) => String(n),
}: {
  values: number[];
  label: string;
  width?: number;
  height?: number;
  format?: (n: number) => string;
}) {
  if (values.length < 2) {
    return (
      <span className="sparkline sparkline--empty" style={{ width, height }} title={`${label}: not enough samples yet`}>
        <span className="visually-hidden">{label}: not enough samples yet</span>
      </span>
    );
  }
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = max - min || 1;
  const pad = 2;
  const step = (width - pad * 2) / (values.length - 1);
  const points = values.map((v, i) => [pad + i * step, height - pad - ((v - min) / span) * (height - pad * 2)] as const);
  const d = points.map(([x, y], i) => `${i ? "L" : "M"}${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
  const last = points.at(-1);
  const latest = values.at(-1);
  if (!last || latest === undefined) return null;
  const summary = `${label}: ${values.length} samples, latest ${format(latest)}, range ${format(min)} to ${format(max)}`;
  return (
    <svg className="sparkline" width={width} height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={summary}>
      <title>{summary}</title>
      <path d={d} fill="none" stroke="var(--chart-1)" strokeWidth="1.5" strokeLinejoin="round" strokeLinecap="round" />
      <circle cx={last[0]} cy={last[1]} r="2.5" fill="var(--chart-1)" stroke="var(--surface)" strokeWidth="1" />
    </svg>
  );
}

export interface HistogramBin {
  /** Lower bound (exclusive), upper bound (inclusive). */
  from: number;
  to: number;
  count: number;
}

/** Converts cumulative "less than or equal" buckets into per-bin counts. */
export function binsFromCumulative(buckets: { leSeconds: number; count: number }[]): HistogramBin[] {
  const sorted = [...buckets].sort((a, b) => a.leSeconds - b.leSeconds);
  let prevLe = 0;
  let prevCount = 0;
  return sorted.map((b) => {
    const bin = { from: prevLe, to: b.leSeconds, count: Math.max(0, b.count - prevCount) };
    prevLe = b.leSeconds;
    prevCount = b.count;
    return bin;
  });
}

/**
 * Bar histogram over ordered bins. Each bar has a hover and focus readout; a
 * table of the same numbers is one click away.
 */
export function Histogram({
  bins,
  label,
  formatBound,
  height = 180,
}: {
  bins: HistogramBin[];
  label: string;
  formatBound: (n: number) => string;
  height?: number;
}) {
  const [active, setActive] = useState<number | null>(null);
  const [asTable, setAsTable] = useState(false);
  const id = useId();
  const max = Math.max(1, ...bins.map((b) => b.count));
  const total = bins.reduce((s, b) => s + b.count, 0);
  const width = 640;
  const left = 40;
  const bottom = 28;
  const top = 8;
  const plotH = height - bottom - top;
  const slot = (width - left) / Math.max(1, bins.length);
  const barW = Math.max(4, slot - 2);
  const ticks = [0, Math.round(max / 2), max];
  const current = active !== null ? bins[active] : undefined;

  return (
    <figure className="histogram" aria-labelledby={`${id}-cap`}>
      <figcaption id={`${id}-cap`} className="histogram__caption">
        <span>{label}</span>
        <button type="button" className="button button--quiet button--small" onClick={() => setAsTable((v) => !v)} aria-pressed={asTable}>
          {asTable ? "Show chart" : "Show table"}
        </button>
      </figcaption>
      {asTable ? (
        <table className="table table--compact">
          <thead>
            <tr>
              <th scope="col">Range</th>
              <th scope="col" className="is-end">
                Messages
              </th>
              <th scope="col" className="is-end">
                Share
              </th>
            </tr>
          </thead>
          <tbody>
            {bins.map((b) => (
              <tr key={b.to}>
                <td>
                  {formatBound(b.from)} to {formatBound(b.to)}
                </td>
                <td className="is-end">{b.count}</td>
                <td className="is-end">{total ? `${((b.count / total) * 100).toFixed(1)}%` : "–"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      ) : (
        <div className="histogram__plot">
          <svg viewBox={`0 0 ${width} ${height}`} width="100%" height={height} preserveAspectRatio="none" role="group" aria-label={label}>
            {ticks.map((t) => {
              const y = top + plotH - (t / max) * plotH;
              return (
                <g key={t}>
                  <line x1={left} x2={width} y1={y} y2={y} stroke="var(--chart-grid)" strokeWidth="1" />
                  <text x={left - 6} y={y + 3} textAnchor="end" className="histogram__tick">
                    {t}
                  </text>
                </g>
              );
            })}
            {bins.map((b, i) => {
              const h = (b.count / max) * plotH;
              const x = left + i * slot + 1;
              const y = top + plotH - h;
              const r = Math.min(3, barW / 2, h);
              const path =
                h <= 0
                  ? ""
                  : `M${x},${top + plotH} V${y + r} Q${x},${y} ${x + r},${y} H${x + barW - r} Q${x + barW},${y} ${x + barW},${y + r} V${top + plotH} Z`;
              return (
                <g key={b.to}>
                  <rect
                    x={left + i * slot}
                    y={top}
                    width={slot}
                    height={plotH}
                    fill={active === i ? "var(--surface-sunk)" : "transparent"}
                    tabIndex={0}
                    role="img"
                    aria-label={`${formatBound(b.from)} to ${formatBound(b.to)}: ${b.count} messages`}
                    onMouseEnter={() => setActive(i)}
                    onMouseLeave={() => setActive(null)}
                    onFocus={() => setActive(i)}
                    onBlur={() => setActive(null)}
                    className="histogram__hit"
                  />
                  {path ? <path d={path} fill="var(--chart-1)" pointerEvents="none" /> : null}
                  {i % Math.ceil(bins.length / 7) === 0 || i === bins.length - 1 ? (
                    <text x={x + barW / 2} y={height - 10} textAnchor="middle" className="histogram__tick">
                      ≤{formatBound(b.to)}
                    </text>
                  ) : null}
                </g>
              );
            })}
            <line x1={left} x2={width} y1={top + plotH} y2={top + plotH} stroke="var(--line-strong)" strokeWidth="1" />
          </svg>
          <div className="histogram__readout" aria-live="polite">
            {current
              ? `${formatBound(current.from)} to ${formatBound(current.to)}: ${current.count} messages (${total ? ((current.count / total) * 100).toFixed(1) : "0"}%)`
              : `${total} messages in ${bins.length} ranges. Hover or focus a bar for its count.`}
          </div>
        </div>
      )}
    </figure>
  );
}

/** Horizontal progress bar with its number written beside it. */
export function ProgressBar({ percent, label }: { percent: number | null; label: string }) {
  if (percent === null) {
    return <span className="muted">Live tail</span>;
  }
  const p = Math.max(0, Math.min(100, percent));
  return (
    <span className="progress">
      <span className="progress__track" role="progressbar" aria-label={label} aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.round(p * 10) / 10}>
        <span className="progress__fill" style={{ width: `${p}%` }} />
      </span>
      <span className="progress__value">{p.toFixed(1)}%</span>
    </span>
  );
}
