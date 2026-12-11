import type { ReactNode } from "react";
import type { DataMode, DataSource, Provenance } from "../api/types";
import { Tooltip } from "./Tooltip";

export type DataSourceValue = DataSource | "unknown";

const SOURCE_TEXT: Record<DataSourceValue, { label: string; explain: string }> = {
  live: { label: "Live", explain: "Read from a public blockchain network." },
  simulated: {
    label: "Simulated",
    explain: "From a local development chain or synthetic data. This is not activity on a public network.",
  },
  unknown: { label: "Source unknown", explain: "The data source for this item could not be determined." },
};

/** Where an entity's data comes from. Rendered beside the identity of every chain-derived entity. */
export function DataSourceBadge({ source }: { source: DataSourceValue }) {
  // A value this build does not know is shown as unknown, never as live.
  const key: DataSourceValue = Object.hasOwn(SOURCE_TEXT, source) ? source : "unknown";
  const t = SOURCE_TEXT[key];
  return (
    <span className={`ds ds--${key}`} data-source-badge={key} title={t.explain}>
      <span className="ds__mark" aria-hidden="true" />
      {t.label}
    </span>
  );
}

const PROVENANCE_TEXT: Record<Provenance, { label: string; explain: string }> = {
  observed: { label: "Observed", explain: "Backed by on-chain evidence the service read itself." },
  inferred: { label: "Inferred", explain: "Derived by a documented rule from observed facts, not seen directly on chain." },
};

/** Whether a fact was observed on chain or inferred by a rule. Explains itself on hover or focus. */
export function ProvenanceBadge({ provenance, rule }: { provenance: Provenance; rule?: string }) {
  const t = PROVENANCE_TEXT[provenance];
  return (
    <Tooltip
      content={
        <>
          <strong>{t.label}.</strong> {t.explain}
          {rule ? <> Rule: {rule}.</> : null}
        </>
      }
    >
      <span className={`prov prov--${provenance}`} data-provenance-badge={provenance}>
        <span className="prov__glyph" aria-hidden="true">
          {provenance === "observed" ? "●" : "◌"}
        </span>
        {t.label}
      </span>
    </Tooltip>
  );
}

/** Marks the whole interface as running against the in-browser mock API. */
export function MockApiMarker() {
  return (
    <Tooltip
      placement="bottom"
      content="Every response on this screen is generated in the browser by the mock API. Nothing here comes from a CCIP Sentinel server."
    >
      <span className="mock-marker" data-mock-marker="">
        Mock API
      </span>
    </Tooltip>
  );
}

export type Tone = "ok" | "warn" | "crit" | "neutral" | "info";

/** Small neutral label for counts, flags and categories. */
export function Tag({ children, tone = "neutral" }: { children: ReactNode; tone?: Tone }) {
  return <span className={`tag tag--${tone}`}>{children}</span>;
}

const MODE_TEXT: Record<DataMode | "unknown", string> = {
  live: "From live data",
  simulated: "From simulated data",
  mixed: "From mixed live and simulated data",
  empty: "No data yet",
  unknown: "Data source unknown",
};

/** States which kind of data an aggregate (a total, a chart) was computed from. */
export function DataModeTag({ mode }: { mode: DataMode }) {
  const key: DataMode | "unknown" = Object.hasOwn(MODE_TEXT, mode) ? mode : "unknown";
  const css = key === "live" ? "live" : key === "simulated" || key === "mixed" ? "simulated" : "unknown";
  return (
    <span className={`ds ds--${css}`} data-mode-tag={key}>
      <span className="ds__mark" aria-hidden="true" />
      {MODE_TEXT[key]}
    </span>
  );
}
