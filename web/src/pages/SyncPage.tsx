import type { UseQueryResult } from "@tanstack/react-query";
import { Link } from "react-router";
import { useSyncStreams } from "../api/queries";
import type { SuccessBody, SyncStream } from "../api/types";
import { useChainIndex, useSearchState } from "../app/hooks";
import { PageHeader } from "../app/Page";
import { ProgressBar } from "../ui/charts";
import { FilterBar, SelectField } from "../ui/Field";
import { formatDuration, formatInt } from "../ui/format";
import { RelativeTime } from "../ui/RelativeTime";
import { StatusPill } from "../ui/StatusPill";
import { EmptyRows, EntityTable, type Column } from "../ui/Table";

/** How a halted stream resumes, by the kind of halt (ARCHITECTURE.md 7.7). */
const HALT_TEXT: Record<NonNullable<SyncStream["haltKind"]>, string> = {
  range_failed: "A range kept failing; it is retried on its own and the stream resumes at the first success.",
  finality_violation: "A block recorded as final was replaced; the stream stays halted until it is resumed by hand.",
};

export function SyncTable({
  query,
  nameOf,
}: {
  query: UseQueryResult<SuccessBody<"listSyncStreams">>;
  nameOf: (selector: string) => string;
}) {
  const columns: Column<SyncStream>[] = [
    { id: "stream", header: "Stream", sortValue: (s) => s.stream, cell: (s) => <code className="code">{s.stream}</code> },
    { id: "kind", header: "Kind", sortValue: (s) => s.kind, cell: (s) => (s.kind === "live" ? "Live tail" : "Backfill") },
    {
      id: "status",
      header: "Status",
      sortValue: (s) => s.status,
      cell: (s) => (
        <span className="stack-tight" data-halt-kind={s.haltKind ?? undefined}>
          <StatusPill value={s.status} />
          {s.haltKind ? <span className="small">{HALT_TEXT[s.haltKind]}</span> : null}
          {s.statusReason ? <span className="muted small">{s.statusReason}</span> : null}
        </span>
      ),
    },
    {
      id: "range",
      header: "Range",
      align: "end",
      sortValue: (s) => s.fromBlock,
      cell: (s) => (
        <span className="num">
          {formatInt(s.fromBlock)} to {s.toBlock === null ? "head" : formatInt(s.toBlock)}
        </span>
      ),
    },
    { id: "next", header: "Next block", align: "end", sortValue: (s) => s.nextBlock, cell: (s) => <span className="num">{formatInt(s.nextBlock)}</span> },
    {
      id: "progress",
      header: "Progress",
      sortValue: (s) => s.percent,
      width: "180px",
      cell: (s) => <ProgressBar percent={s.percent} label={`${s.stream} on ${nameOf(s.chainSelector)}`} />,
    },
    {
      id: "rate",
      header: "Blocks/s",
      align: "end",
      sortValue: (s) => s.blocksPerSecond,
      cell: (s) => <span className="num">{s.blocksPerSecond === null ? "–" : formatInt(s.blocksPerSecond)}</span>,
    },
    { id: "eta", header: "ETA", align: "end", sortValue: (s) => s.etaSeconds, cell: (s) => <span className="num">{formatDuration(s.etaSeconds)}</span> },
    { id: "updated", header: "Updated", sortValue: (s) => s.updatedAt, cell: (s) => <RelativeTime iso={s.updatedAt} /> },
  ];
  return (
    <EntityTable
      label="Sync streams"
      entity={{
        kind: "chain",
        header: "Chain",
        dataSource: (s) => s.dataSource,
        sortValue: (s) => nameOf(s.chainSelector),
        identity: (s) => <Link to={`/chains/${s.chainSelector}`}>{nameOf(s.chainSelector)}</Link>,
      }}
      columns={columns}
      rows={query.data?.items}
      rowKey={(s) => `${s.chainSelector}/${s.stream}`}
      status={query.status}
      error={query.error}
      onRetry={() => void query.refetch()}
      fetching={query.isFetching && !query.isPending}
      rowTone={(s) => (s.status === "halted" ? "crit" : undefined)}
      empty={<EmptyRows title="No sync streams">Streams appear once indexing starts on a chain.</EmptyRows>}
    />
  );
}

export function SyncPage() {
  const search = useSearchState();
  const chainSelector = search.get("chainSelector");
  const { list, nameOf } = useChainIndex();
  const sync = useSyncStreams({ chainSelector: chainSelector || undefined });
  return (
    <>
      <PageHeader title="Sync" description="Indexing streams per chain: the live tail that follows the head and any historical backfills, with progress and throughput." />
      <FilterBar active={search.active} onReset={search.clear}>
        <SelectField
          label="Chain"
          value={chainSelector}
          onChange={(v) => search.set("chainSelector", v)}
          options={list.map((c) => ({ value: c.selector, label: c.displayName }))}
          allLabel="All chains"
        />
      </FilterBar>
      <SyncTable query={sync} nameOf={nameOf} />
    </>
  );
}
