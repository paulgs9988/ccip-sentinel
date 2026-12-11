import { Link } from "react-router";
import { useIncidents, useStatsOverview, useSyncStreams } from "../api/queries";
import type { Incident, SyncStream } from "../api/types";
import { useChainIndex } from "../app/hooks";
import { PageHeader } from "../app/Page";
import { DataModeTag } from "../ui/Badge";
import { Panel } from "../ui/Card";
import { ProgressBar } from "../ui/charts";
import { EntityCard } from "../ui/Entity";
import { formatDecimal, formatDuration, formatInt } from "../ui/format";
import { KeyValueList } from "../ui/KeyValue";
import { RelativeTime } from "../ui/RelativeTime";
import { Empty, ErrorState, Loading } from "../ui/States";
import { StatusPill } from "../ui/StatusPill";
import { EmptyRows, EntityTable, type Column } from "../ui/Table";
import { IncidentScope } from "./IncidentsPage";

function Headline() {
  const stats = useStatsOverview({ windowSeconds: 86_400 });
  if (stats.isPending) return <Loading label="Loading totals" />;
  if (stats.isError) return <ErrorState error={stats.error} onRetry={() => void stats.refetch()} context="Totals" />;
  const s = stats.data;
  const items: { label: string; value: string; to: string; alert?: boolean }[] = [
    { label: "Messages, 24h", value: formatInt(s.messagesTotal), to: "/messages" },
    { label: "Pending", value: formatInt(s.pending), to: "/messages?state=sent&state=source_finalized&state=committed" },
    { label: "Failed", value: formatInt(s.failed), to: "/messages?state=failed", alert: s.failed > 0 },
    { label: "Stalled", value: formatInt(s.stalled), to: "/messages?flag=stalled", alert: s.stalled > 0 },
    { label: "Open incidents", value: formatInt(s.openIncidents), to: "/incidents?status=open", alert: s.openIncidents > 0 },
    { label: "Chains live", value: `${s.chainsLive} of ${s.chainsTotal}`, to: "/chains", alert: s.chainsLive < s.chainsTotal },
  ];
  // The figures come with their own data mode, which is authoritative for them
  // (the banner reflects /meta, which may have been fetched earlier).
  return (
    <section className="headline-block" aria-label="Last 24 hours" data-mode={s.dataMode}>
      <p className="headline-block__mode">
        Last 24 hours <DataModeTag mode={s.dataMode} />
      </p>
    <dl className="headline">
      {items.map((i) => (
        <div key={i.label} className={`headline__item${i.alert ? " is-alert" : ""}`}>
          <dt>{i.label}</dt>
          <dd>
            <Link to={i.to} className="num">
              {i.value}
            </Link>
          </dd>
        </div>
      ))}
    </dl>
    </section>
  );
}

function ChainHealth() {
  const { chains } = useChainIndex();
  if (chains.isPending) return <Loading label="Loading chains" />;
  if (chains.isError) return <ErrorState error={chains.error} onRetry={() => void chains.refetch()} />;
  if (chains.data.items.length === 0) return <Empty title="No chains configured">Configure at least one chain to start indexing.</Empty>;
  return (
    <div className="card-grid">
      {chains.data.items.map((c) => (
        <EntityCard key={c.selector} kind="chain" dataSource={c.dataSource} title={c.displayName} to={`/chains/${c.selector}`} status={<StatusPill value={c.status} />}>
          <KeyValueList
            items={[
              {
                label: "Head",
                value: c.head ? (
                  <>
                    <span className="num">{formatInt(c.head.number)}</span> <span className="muted small"><RelativeTime iso={c.head.timestamp} /></span>
                  </>
                ) : (
                  "Not seen"
                ),
              },
              {
                label: "Ingest lag",
                value: (
                  <span className="num">
                    {formatInt(c.ingest.lagBlocks)} blocks, {formatDecimal(c.ingest.lagSeconds)}s
                  </span>
                ),
              },
              {
                label: "Providers",
                value: (
                  <span className={c.providersHealthy < c.providersTotal ? "tone--warn" : undefined}>
                    {c.providersHealthy} of {c.providersTotal} healthy
                  </span>
                ),
              },
            ]}
          />
          {c.statusReason ? <p className="small muted">{c.statusReason}</p> : null}
        </EntityCard>
      ))}
    </div>
  );
}

function OpenIncidents() {
  const incidents = useIncidents({ status: "open", limit: 8 });
  const { nameOf } = useChainIndex();
  const columns: Column<Incident>[] = [
    { id: "severity", header: "Severity", cell: (i) => <StatusPill value={i.severity} /> },
    { id: "scope", header: "Affects", cell: (i) => <IncidentScope incident={i} nameOf={nameOf} /> },
    { id: "opened", header: "Opened", cell: (i) => <RelativeTime iso={i.openedAt} /> },
  ];
  return (
    <EntityTable
      label="Open incidents"
      entity={{
        kind: "incident",
        header: "Incident",
        dataSource: (i) => i.dataSource,
        provenance: (i) => i.provenance,
        identity: (i) => <Link to={`/incidents/${i.id}`}>{i.title}</Link>,
      }}
      columns={columns}
      rows={incidents.data?.items}
      rowKey={(i) => i.id}
      status={incidents.status}
      error={incidents.error}
      onRetry={() => void incidents.refetch()}
      empty={<EmptyRows title="No open incidents">Nothing needs attention right now.</EmptyRows>}
    />
  );
}

function SyncProgress() {
  const sync = useSyncStreams();
  const { nameOf } = useChainIndex();
  const rows = sync.data?.items.filter((s) => s.kind === "backfill" || s.status !== "active");
  const columns: Column<SyncStream>[] = [
    { id: "stream", header: "Stream", cell: (s) => <code className="code">{s.stream}</code> },
    { id: "status", header: "Status", cell: (s) => <StatusPill value={s.status} /> },
    { id: "progress", header: "Progress", width: "200px", cell: (s) => <ProgressBar percent={s.percent} label={`${s.stream} on ${nameOf(s.chainSelector)}`} /> },
    { id: "eta", header: "ETA", align: "end", cell: (s) => <span className="num">{formatDuration(s.etaSeconds)}</span> },
  ];
  return (
    <EntityTable
      label="Backfills"
      entity={{
        kind: "chain",
        header: "Chain",
        dataSource: (s) => s.dataSource,
        identity: (s) => <Link to={`/chains/${s.chainSelector}`}>{nameOf(s.chainSelector)}</Link>,
      }}
      columns={columns}
      rows={rows}
      rowKey={(s) => `${s.chainSelector}/${s.stream}`}
      status={sync.status}
      error={sync.error}
      onRetry={() => void sync.refetch()}
      empty={<EmptyRows title="No backfills">Every chain is following its head; no historical range is being indexed.</EmptyRows>}
    />
  );
}

export function OverviewPage() {
  return (
    <>
      <PageHeader title="Overview" description="Health of every indexed chain, what needs attention, and how far historical indexing has come." />
      <Headline />
      <Panel title="Chain health" actions={<Link to="/chains">All chain details</Link>}>
        <ChainHealth />
      </Panel>
      <div className="grid grid--2">
        <Panel title="Open incidents" flush actions={<Link to="/incidents?status=open">All open incidents</Link>}>
          <OpenIncidents />
        </Panel>
        <Panel title="Sync progress" flush actions={<Link to="/sync">All streams</Link>}>
          <SyncProgress />
        </Panel>
      </div>
    </>
  );
}
