import { useLanes, useStatsLatency } from "../api/queries";
import { LATENCY_STAGES, type Lane, type LatencyStage } from "../api/types";
import { useChainIndex, useSearchState } from "../app/hooks";
import { PageHeader } from "../app/Page";
import { Panel } from "../ui/Card";
import { ChainRefLabel } from "../ui/Entity";
import { binsFromCumulative, Histogram } from "../ui/charts";
import { FilterBar, SelectField } from "../ui/Field";
import { formatDuration, formatInt } from "../ui/format";
import { Empty, ErrorState, Loading } from "../ui/States";
import { EmptyRows, EntityTable, type Column } from "../ui/Table";

const WINDOWS = [
  { value: "3600", label: "Last hour" },
  { value: "21600", label: "Last 6 hours" },
  { value: "86400", label: "Last 24 hours" },
  { value: "604800", label: "Last 7 days" },
  { value: "2592000", label: "Last 30 days" },
];

const STAGE_TEXT: Record<LatencyStage, string> = {
  source_finality: "Send to source finality",
  commit: "Source finality to commit",
  execution: "Commit to execution",
  end_to_end: "Send to execution (end to end)",
};

export function LatencyPage() {
  const search = useSearchState();
  const sourceSelector = search.get("sourceSelector");
  const destSelector = search.get("destSelector");
  const stage = (search.get("stage") || "end_to_end") as LatencyStage;
  const windowSeconds = Number(search.get("window") || "86400");
  const { list } = useChainIndex();
  const stats = useStatsLatency({
    sourceSelector: sourceSelector || undefined,
    destSelector: destSelector || undefined,
    stage,
    windowSeconds,
  });
  const lanes = useLanes();
  const chainOptions = list.map((c) => ({ value: c.selector, label: c.displayName }));

  const laneColumns: Column<Lane>[] = [
    { id: "messages", header: "Messages (24h)", align: "end", sortValue: (l) => l.stats.messages, cell: (l) => <span className="num">{formatInt(l.stats.messages)}</span> },
    { id: "pending", header: "Pending", align: "end", sortValue: (l) => l.stats.pending, cell: (l) => <span className="num">{formatInt(l.stats.pending)}</span> },
    { id: "failed", header: "Failed", align: "end", sortValue: (l) => l.stats.failed, cell: (l) => <span className="num">{formatInt(l.stats.failed)}</span> },
    { id: "p50", header: "p50", align: "end", sortValue: (l) => l.stats.p50Seconds, cell: (l) => <span className="num">{formatDuration(l.stats.p50Seconds)}</span> },
    { id: "p95", header: "p95", align: "end", sortValue: (l) => l.stats.p95Seconds, cell: (l) => <span className="num">{formatDuration(l.stats.p95Seconds)}</span> },
    {
      id: "inspect",
      header: <span className="visually-hidden">Actions</span>,
      cell: (l) => (
        <button
          type="button"
          className="button button--quiet button--small"
          onClick={() => search.setMany({ sourceSelector: l.source.selector, destSelector: l.dest.selector })}
        >
          Show distribution
        </button>
      ),
    },
  ];

  let body;
  if (stats.isPending) body = <Loading label="Loading latency" />;
  else if (stats.isError && !stats.data) body = <ErrorState error={stats.error} onRetry={() => void stats.refetch()} />;
  else if (stats.data.count === 0)
    body = (
      <Empty title="No samples in this window">
        No message reached the end of this stage in the selected window and lanes. Try a longer window or another stage.
      </Empty>
    );
  else {
    const s = stats.data;
    const lastBucket = [...s.histogram].sort((a, b) => a.leSeconds - b.leSeconds).at(-1);
    body = (
      <div className="latency">
        <dl className="percentiles" aria-label="Percentiles">
          {(["p50", "p90", "p95", "p99"] as const).map((p) => (
            <div key={p} className="percentiles__item">
              <dt>{p}</dt>
              <dd className="num">{formatDuration(s.percentiles[p])}</dd>
            </div>
          ))}
          <div className="percentiles__item percentiles__item--count">
            <dt>Samples</dt>
            <dd className="num">{formatInt(s.count)}</dd>
          </div>
        </dl>
        <Histogram
          bins={binsFromCumulative(s.histogram)}
          label={`${STAGE_TEXT[s.stage]}: messages per latency range`}
          formatBound={(n) => formatDuration(n)}
        />
        {lastBucket && lastBucket.count < s.count ? (
          <p className="muted small">
            {formatInt(s.count - lastBucket.count)} samples are slower than the last range and are not drawn.
          </p>
        ) : null}
      </div>
    );
  }

  return (
    <>
      <PageHeader title="Latency" description="How long messages take at each stage, as percentiles and as a distribution over the selected window." />
      <FilterBar active={search.active} onReset={search.clear}>
        <SelectField label="Source" value={sourceSelector} onChange={(v) => search.set("sourceSelector", v)} options={chainOptions} allLabel="Any source" />
        <SelectField label="Destination" value={destSelector} onChange={(v) => search.set("destSelector", v)} options={chainOptions} allLabel="Any destination" />
        <SelectField
          label="Stage"
          value={stage}
          onChange={(v) => search.set("stage", v === "end_to_end" ? "" : v)}
          options={LATENCY_STAGES.map((s) => ({ value: s, label: STAGE_TEXT[s] }))}
          allLabel={null}
        />
        <SelectField label="Window" value={String(windowSeconds)} onChange={(v) => search.set("window", v === "86400" ? "" : v)} options={WINDOWS} allLabel={null} />
      </FilterBar>
      <Panel title={STAGE_TEXT[stage]}>{body}</Panel>
      <Panel title="Lanes" flush>
        <EntityTable
          label="Lanes"
          entity={{
            kind: "lane",
            header: "Lane",
            dataSource: (l) => l.dataSource,
            sortValue: (l) => `${l.source.displayName} ${l.dest.displayName}`,
            identity: (l) => (
              <span className="lane">
                <ChainRefLabel chain={l.source} />
                <span className="lane__arrow" aria-label="to">
                  →
                </span>
                <ChainRefLabel chain={l.dest} />
              </span>
            ),
          }}
          columns={laneColumns}
          rows={lanes.data?.items}
          rowKey={(l) => l.id}
          status={lanes.status}
          error={lanes.error}
          onRetry={() => void lanes.refetch()}
          rowTone={(l) => (l.source.selector === sourceSelector && l.dest.selector === destSelector ? "info" : undefined)}
          empty={<EmptyRows title="No lanes">Lanes appear once their on-ramp and off-ramp contracts are configured.</EmptyRows>}
        />
      </Panel>
    </>
  );
}
