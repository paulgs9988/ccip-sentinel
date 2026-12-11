import type { UseQueryResult } from "@tanstack/react-query";
import { useState } from "react";
import { Link } from "react-router";
import { useReconciliations, useReorgs } from "../api/queries";
import type { BlockRef, ReconciliationRun, Reorg, SuccessBody } from "../api/types";
import { useChainIndex, useCursorPages, useSearchState } from "../app/hooks";
import { PageHeader } from "../app/Page";
import type { DataSourceValue } from "../ui/Badge";
import { EntityIdentity } from "../ui/Entity";
import { FilterBar, SelectField } from "../ui/Field";
import { formatInt } from "../ui/format";
import { CopyableHash } from "../ui/Hash";
import { RelativeTime } from "../ui/RelativeTime";
import { StatusPill } from "../ui/StatusPill";
import { DataTable, EmptyRows, EntityTable, type Column, type CursorPagination } from "../ui/Table";
import { Tabs } from "../ui/Tabs";
import { Tooltip } from "../ui/Tooltip";

function Block({ block, label }: { block: BlockRef | undefined; label: string }) {
  if (!block) return <span className="muted">None survived</span>;
  return (
    <span className="stack-tight">
      <span className="num">{formatInt(block.number)}</span>
      <CopyableHash value={block.hash} label={`${label} hash`} />
    </span>
  );
}

export function ReorgsTable({
  query,
  nameOf,
  pagination,
}: {
  query: UseQueryResult<SuccessBody<"listReorgs">>;
  nameOf: (selector: string) => string;
  pagination?: CursorPagination;
}) {
  const columns: Column<Reorg>[] = [
    {
      id: "chain",
      header: "Chain",
      sortValue: (r) => nameOf(r.chainSelector),
      cell: (r) => <Link to={`/chains/${r.chainSelector}`}>{nameOf(r.chainSelector)}</Link>,
    },
    {
      id: "depth",
      header: (
        <Tooltip content="Upper bound: old tip height minus the surviving ancestor's height. The exact fork point is not known because not every header is stored.">
          Depth (at most)
        </Tooltip>
      ),
      align: "end",
      sortValue: (r) => r.depth,
      cell: (r) => (
        <span className="num" aria-label={`at most ${r.depth} blocks`}>
          ≤ {formatInt(r.depth)}
        </span>
      ),
    },
    { id: "ancestor", header: "Ancestor", align: "end", cell: (r) => <Block block={r.ancestor} label="ancestor block" /> },
    { id: "oldTip", header: "Old tip", align: "end", cell: (r) => <Block block={r.oldTip} label="old tip block" /> },
    { id: "newHead", header: "New head", align: "end", cell: (r) => <Block block={r.newHead} label="new head block" /> },
    {
      id: "orphaned",
      header: "Orphaned blocks / logs",
      align: "end",
      sortValue: (r) => r.logsOrphaned,
      cell: (r) => (
        <span className="num">
          {formatInt(r.blocksOrphaned)} / {formatInt(r.logsOrphaned)}
        </span>
      ),
    },
    {
      id: "finality",
      header: "Beyond finality",
      sortValue: (r) => r.beyondFinality,
      cell: (r) =>
        r.beyondFinality ? <StatusPill value="beyond" tone="crit" label="Beyond finality: ingest halted" /> : <span className="muted">No</span>,
    },
  ];
  return (
    <EntityTable
      label="Reorgs"
      entity={{
        kind: "reorg",
        header: "Detected",
        dataSource: (r) => r.dataSource,
        sortValue: (r) => r.detectedAt,
        identity: (r) => (
          <span className="stack-tight">
            <RelativeTime iso={r.detectedAt} />
            <span className="muted small">{r.id}</span>
          </span>
        ),
      }}
      columns={columns}
      rows={query.data?.items}
      rowKey={(r) => r.id}
      status={query.status}
      error={query.error}
      onRetry={() => void query.refetch()}
      fetching={query.isFetching && !query.isPending}
      pagination={pagination}
      rowTone={(r) => (r.beyondFinality ? "crit" : undefined)}
      empty={<EmptyRows title="No reorgs detected">No stored block has been replaced on this selection.</EmptyRows>}
    />
  );
}

function ReconciliationsTable({
  query,
  nameOf,
  sourceOf,
  pagination,
}: {
  query: UseQueryResult<SuccessBody<"listReconciliations">>;
  nameOf: (selector: string) => string;
  sourceOf: (selector: string) => DataSourceValue;
  pagination: CursorPagination;
}) {
  const columns: Column<ReconciliationRun>[] = [
    { id: "checked", header: "Checked", sortValue: (r) => r.checkedAt, cell: (r) => <RelativeTime iso={r.checkedAt} /> },
    {
      id: "chain",
      header: "Chain",
      sortValue: (r) => nameOf(r.chainSelector),
      cell: (r) => (
        <EntityIdentity kind="chain" dataSource={sourceOf(r.chainSelector)}>
          <Link to={`/chains/${r.chainSelector}`}>{nameOf(r.chainSelector)}</Link>
        </EntityIdentity>
      ),
    },
    {
      id: "range",
      header: "Blocks",
      align: "end",
      sortValue: (r) => r.fromBlock,
      cell: (r) => (
        <span className="num">
          {formatInt(r.fromBlock)} to {formatInt(r.toBlock)}
        </span>
      ),
    },
    { id: "stored", header: "Stored", align: "end", sortValue: (r) => r.logsStored, cell: (r) => <span className="num">{formatInt(r.logsStored)}</span> },
    { id: "refetched", header: "Re-fetched", align: "end", sortValue: (r) => r.logsRefetched, cell: (r) => <span className="num">{formatInt(r.logsRefetched)}</span> },
    { id: "missing", header: "Missing", align: "end", sortValue: (r) => r.missing, cell: (r) => <span className="num">{formatInt(r.missing)}</span> },
    { id: "extra", header: "Extra", align: "end", sortValue: (r) => r.extra, cell: (r) => <span className="num">{formatInt(r.extra)}</span> },
    {
      id: "result",
      header: "Result",
      sortValue: (r) => r.missing + r.extra,
      cell: (r) =>
        r.missing + r.extra === 0 ? (
          <StatusPill value="match" tone="ok" label="Match" />
        ) : r.repaired ? (
          <StatusPill value="repaired" tone="warn" label="Mismatch, repaired" />
        ) : (
          <StatusPill value="mismatch" tone="crit" label="Mismatch" />
        ),
    },
  ];
  return (
    <DataTable
      label="Reconciliation runs"
      columns={columns}
      rows={query.data?.items}
      rowKey={(r) => r.id}
      status={query.status}
      error={query.error}
      onRetry={() => void query.refetch()}
      fetching={query.isFetching && !query.isPending}
      pagination={pagination}
      empty={<EmptyRows title="No reconciliation runs">Runs appear after finalized ranges are re-read and compared.</EmptyRows>}
    />
  );
}

export function ReorgsPage() {
  const search = useSearchState();
  const chainSelector = search.get("chainSelector");
  const [tab, setTab] = useState("reorgs");
  const { list, nameOf, sourceOf } = useChainIndex();
  const reorgPages = useCursorPages(`reorgs:${chainSelector}`);
  const reconPages = useCursorPages(`recon:${chainSelector}`);
  const reorgs = useReorgs({ chainSelector: chainSelector || undefined, cursor: reorgPages.cursor });
  const recons = useReconciliations({ chainSelector: chainSelector || undefined, cursor: reconPages.cursor });
  return (
    <>
      <PageHeader
        title="Reorgs"
        description="Chain reorganisations that replaced stored blocks, and reconciliation runs that re-read finalized ranges to confirm nothing was missed."
      />
      <FilterBar active={search.active} onReset={search.clear}>
        <SelectField
          label="Chain"
          value={chainSelector}
          onChange={(v) => search.set("chainSelector", v)}
          options={list.map((c) => ({ value: c.selector, label: c.displayName }))}
          allLabel="All chains"
        />
      </FilterBar>
      <Tabs
        label="Reorg views"
        value={tab}
        onChange={setTab}
        items={[
          {
            id: "reorgs",
            label: "Reorgs",
            content: (
              <ReorgsTable
                query={reorgs}
                nameOf={nameOf}
                pagination={{
                  page: reorgPages.page,
                  hasPrevious: reorgPages.hasPrevious,
                  hasNext: Boolean(reorgs.data?.nextCursor),
                  onPrevious: reorgPages.previous,
                  onNext: () => reorgPages.next(reorgs.data?.nextCursor),
                }}
              />
            ),
          },
          {
            id: "reconciliations",
            label: "Reconciliation runs",
            content: (
              <ReconciliationsTable
                query={recons}
                nameOf={nameOf}
                sourceOf={sourceOf}
                pagination={{
                  page: reconPages.page,
                  hasPrevious: reconPages.hasPrevious,
                  hasNext: Boolean(recons.data?.nextCursor),
                  onPrevious: reconPages.previous,
                  onNext: () => reconPages.next(recons.data?.nextCursor),
                }}
              />
            ),
          },
        ]}
      />
    </>
  );
}
