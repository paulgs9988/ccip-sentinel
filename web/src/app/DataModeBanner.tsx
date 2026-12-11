import type { DataMode } from "../api/types";
import { asApiError } from "../api/errors";
import { useMeta } from "../api/queries";

const COPY: Record<DataMode, { title: string; text: string }> = {
  live: { title: "Live data", text: "Everything shown is read from public blockchain networks." },
  simulated: {
    title: "Simulated data",
    text: "Nothing shown here is activity on a public blockchain network. It comes from local development chains or synthetic data.",
  },
  mixed: {
    title: "Mixed live and simulated data",
    text: "Some chains are simulated. Check the badge beside each chain, lane, message and incident before acting on it.",
  },
  empty: { title: "No data yet", text: "The indexer has not stored anything from any chain." },
};

/** Persistent banner stating which kind of data the service is serving (GET /api/v1/meta dataMode). */
export function DataModeBanner() {
  const meta = useMeta();
  if (meta.isPending) {
    return (
      <div className="mode-banner mode-banner--pending" data-mode="pending" role="region" aria-label="Data source">
        <strong>Checking data source…</strong>
      </div>
    );
  }
  if (meta.isError) {
    const e = asApiError(meta.error);
    return (
      <div className="mode-banner mode-banner--unknown" data-mode="unknown" role="region" aria-label="Data source">
        <strong>Data source unknown.</strong>{" "}
        <span>
          Service metadata could not be loaded ({e.title}), so the data on screen cannot be confirmed as live or simulated.
          {e.requestId ? ` Request id ${e.requestId}.` : ""}
        </span>
      </div>
    );
  }
  const mode = meta.data.dataMode;
  const copy = Object.hasOwn(COPY, mode) ? COPY[mode] : undefined;
  if (!copy) {
    return (
      <div className="mode-banner mode-banner--unknown" data-mode="unknown" role="region" aria-label="Data source">
        <strong>Data source unknown.</strong> <span>The service reported a data mode this dashboard does not recognise.</span>
      </div>
    );
  }
  return (
    <div className={`mode-banner mode-banner--${mode}`} data-mode={mode} role="region" aria-label="Data source">
      <span className="mode-banner__mark" aria-hidden="true" />
      <strong>{copy.title}.</strong> <span>{copy.text}</span>
    </div>
  );
}
