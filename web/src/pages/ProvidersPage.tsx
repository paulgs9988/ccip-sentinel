import type { UseQueryResult } from "@tanstack/react-query";
import { Link } from "react-router";
import { useProviders } from "../api/queries";
import type { Provider, SuccessBody } from "../api/types";
import { useChainIndex, useSearchState } from "../app/hooks";
import { PageHeader } from "../app/Page";
import type { DataSourceValue } from "../ui/Badge";
import { FilterBar, SelectField } from "../ui/Field";
import { formatInt, formatPercent, humanize } from "../ui/format";
import { RelativeTime } from "../ui/RelativeTime";
import { StatusPill } from "../ui/StatusPill";
import { EmptyRows, EntityTable, type Column } from "../ui/Table";

export function ProvidersTable({
  query,
  sourceOf,
  nameOf,
  hideChain = false,
}: {
  query: UseQueryResult<SuccessBody<"listProviders">>;
  sourceOf: (selector: string) => DataSourceValue;
  nameOf: (selector: string) => string;
  hideChain?: boolean;
}) {
  const columns: Column<Provider>[] = [
    ...(hideChain
      ? []
      : [
          {
            id: "chain",
            header: "Chain",
            sortValue: (p: Provider) => nameOf(p.chainSelector),
            cell: (p: Provider) => <Link to={`/chains/${p.chainSelector}`}>{nameOf(p.chainSelector)}</Link>,
          },
        ]),
    { id: "state", header: "State", sortValue: (p) => p.state, cell: (p) => <StatusPill value={p.state} /> },
    {
      id: "circuit",
      header: "Circuit",
      sortValue: (p) => p.circuit,
      cell: (p) => <StatusPill value={p.circuit} label={humanize(p.circuit)} />,
    },
    {
      id: "latency",
      header: "Latency p50 / p95",
      align: "end",
      sortValue: (p) => p.latencyMs.p95,
      cell: (p) => (
        <span className="num">
          {formatInt(p.latencyMs.p50)} / {formatInt(p.latencyMs.p95)} ms
        </span>
      ),
    },
    {
      id: "success",
      header: "Success",
      align: "end",
      sortValue: (p) => p.successRate,
      cell: (p) => (
        <span className="stack-tight">
          <span className="num">{formatPercent(p.successRate)}</span>
          <span className="muted small">over {Math.round(p.windowSeconds / 60)} min</span>
        </span>
      ),
    },
    {
      id: "rpm",
      header: "Req/min",
      align: "end",
      sortValue: (p) => p.requestsPerMinute,
      cell: (p) => <span className="num">{formatInt(p.requestsPerMinute)}</span>,
    },
    {
      id: "limited",
      header: "Rate limited",
      align: "end",
      sortValue: (p) => p.rateLimitedCount,
      cell: (p) => <span className="num">{formatInt(p.rateLimitedCount)}</span>,
    },
    {
      id: "failures",
      header: "Failures in a row",
      align: "end",
      sortValue: (p) => p.consecutiveFailures,
      cell: (p) => <span className="num">{formatInt(p.consecutiveFailures)}</span>,
    },
    {
      id: "head",
      header: "Head lag",
      align: "end",
      sortValue: (p) => p.headLagBlocks,
      cell: (p) => <span className="num">{p.headLagBlocks !== undefined ? `${formatInt(p.headLagBlocks)} blocks` : "–"}</span>,
    },
    {
      id: "lastError",
      header: "Last error",
      sortValue: (p) => p.lastError?.at,
      cell: (p) =>
        p.lastError ? (
          <span className="stack-tight error-text">
            <span>
              <strong>{humanize(p.lastError.kind)}</strong> <RelativeTime iso={p.lastError.at} />
            </span>
            <span className="muted small clamp">{p.lastError.message}</span>
          </span>
        ) : (
          <span className="muted">None</span>
        ),
    },
  ];
  return (
    <EntityTable
      label="RPC providers"
      entity={{
        kind: "provider",
        header: "Provider",
        dataSource: (p) => sourceOf(p.chainSelector),
        sortValue: (p) => p.name,
        identity: (p) => (
          <span className="stack-tight">
            <span>{p.name}</span>
            <span className="muted small">
              {p.host}
              {p.supportsFinalizedTag ? "" : ", no finalized tag"}
            </span>
          </span>
        ),
      }}
      columns={columns}
      rows={query.data?.items}
      rowKey={(p) => `${p.chainSelector}/${p.name}`}
      status={query.status}
      error={query.error}
      onRetry={() => void query.refetch()}
      fetching={query.isFetching && !query.isPending}
      rowTone={(p) => (p.state === "circuit_open" ? "crit" : p.state === "healthy" ? undefined : "warn")}
      empty={<EmptyRows title="No providers">No RPC providers are configured for this selection.</EmptyRows>}
    />
  );
}

export function ProvidersPage() {
  const search = useSearchState();
  const chainSelector = search.get("chainSelector");
  const { list, sourceOf, nameOf } = useChainIndex();
  const providers = useProviders({ chainSelector: chainSelector || undefined });
  return (
    <>
      <PageHeader
        title="Providers"
        description="Health of each RPC provider: state, circuit breaker, latency and success rate over the provider's window, and the most recent error."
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
      <ProvidersTable query={providers} sourceOf={sourceOf} nameOf={nameOf} />
    </>
  );
}
