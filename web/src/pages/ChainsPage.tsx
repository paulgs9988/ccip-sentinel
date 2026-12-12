import { Link } from "react-router";
import { useChains } from "../api/queries";
import type { Chain } from "../api/types";
import { PageHeader } from "../app/Page";
import { Sparkline } from "../ui/charts";
import { formatInt, humanize } from "../ui/format";
import { RelativeTime } from "../ui/RelativeTime";
import { StatusPill } from "../ui/StatusPill";
import { EmptyRows, EntityTable, type Column } from "../ui/Table";
import { FinalityPolicyText, useLagHistory } from "./shared";

export function ChainsPage() {
  const chains = useChains();
  const lag = useLagHistory(chains.data?.items, chains.dataUpdatedAt);
  const columns: Column<Chain>[] = [
    {
      id: "status",
      header: "Status",
      sortValue: (c) => c.status,
      cell: (c) => (
        <span className="stack-tight">
          <StatusPill value={c.status} />
          {c.statusReason ? <span className="muted small">{c.statusReason}</span> : null}
        </span>
      ),
    },
    {
      id: "head",
      header: "Head",
      align: "end",
      sortValue: (c) => c.head?.number,
      cell: (c) =>
        c.head ? (
          <span className="stack-tight">
            <span className="num">{formatInt(c.head.number)}</span>
            <span className="muted small">
              <RelativeTime iso={c.head.timestamp} />
            </span>
          </span>
        ) : (
          <span className="muted">Not seen</span>
        ),
    },
    {
      id: "finalized",
      header: "Finalized",
      align: "end",
      sortValue: (c) => c.finalized?.number,
      cell: (c) =>
        c.finalized ? (
          <span className="stack-tight">
            <span className="num">{formatInt(c.finalized.number)}</span>
            <span className="muted small">
              {c.head ? `${formatInt(c.head.number - c.finalized.number)} behind head` : null}
            </span>
          </span>
        ) : (
          <span className="muted">Not reported</span>
        ),
    },
    {
      id: "verified",
      header: "Verified through",
      align: "end",
      sortValue: (c) => c.verifiedThrough,
      cell: (c) =>
        c.verifiedThrough !== undefined ? <span className="num">{formatInt(c.verifiedThrough)}</span> : <span className="muted">Not yet</span>,
    },
    { id: "finality", header: "Finality policy", cell: (c) => <FinalityPolicyText finality={c.finality} /> },
    {
      id: "lag",
      header: "Ingest lag (trend since this page opened)",
      align: "end",
      sortValue: (c) => (c.ingest ? c.ingest.lagBlocks : null),
      cell: (c) =>
        c.ingest === null ? (
          <span className="muted">Not started</span>
        ) : (
        <span className="lag-cell">
          <span className="stack-tight">
            <span className="num">{formatInt(c.ingest.lagBlocks)} blocks</span>
          </span>
          <Sparkline values={lag[c.selector] ?? []} label={`Ingest lag of ${c.displayName} in blocks since this page opened`} format={(n) => `${formatInt(n)} blocks`} />
        </span>
      ),
    },
    {
      id: "providers",
      header: "Providers",
      align: "end",
      sortValue: (c) => c.providersHealthy / Math.max(1, c.providersTotal),
      cell: (c) => (
        <Link to={`/providers?chainSelector=${c.selector}`} className="num">
          {c.providersHealthy}/{c.providersTotal} healthy
        </Link>
      ),
    },
  ];
  return (
    <>
      <PageHeader
        title="Chains"
        description="Indexing status per chain: chain head, finalized block, the finality policy in force and where it comes from, and how far ingestion trails the head. The lag trend covers only the time this page has been open."
      />
      <EntityTable
        label="Chains"
        entity={{
          kind: "chain",
          header: "Chain",
          dataSource: (c) => c.dataSource,
          sortValue: (c) => c.displayName,
          identity: (c) => (
            <span className="stack-tight">
              <Link to={`/chains/${c.selector}`}>{c.displayName}</Link>
              <span className="muted small">
                {humanize(c.networkType)}, chain id {c.chainId}
              </span>
            </span>
          ),
        }}
        columns={columns}
        rows={chains.data?.items}
        rowKey={(c) => c.selector}
        status={chains.status}
        error={chains.error}
        onRetry={() => void chains.refetch()}
        fetching={chains.isFetching && !chains.isPending}
        rowTone={(c) => (c.status === "halted" ? "crit" : c.status === "degraded" ? "warn" : undefined)}
        empty={<EmptyRows title="No chains configured">Chains appear here once the indexer is configured with at least one chain.</EmptyRows>}
      />
    </>
  );
}
