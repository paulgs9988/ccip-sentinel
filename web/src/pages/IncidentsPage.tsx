import { Link } from "react-router";
import { useIncidents } from "../api/queries";
import { INCIDENT_KINDS, INCIDENT_STATUSES, SEVERITIES, type Incident, type IncidentKind, type IncidentStatus, type Severity } from "../api/types";
import { hasNextPage, useChainIndex, useCursorPages, useSearchState } from "../app/hooks";
import { PageHeader } from "../app/Page";
import { FilterBar, SelectField } from "../ui/Field";
import { humanize, truncateMiddle } from "../ui/format";
import { RelativeTime } from "../ui/RelativeTime";
import { StatusPill } from "../ui/StatusPill";
import { EmptyRows, EntityTable, type Column } from "../ui/Table";

export function IncidentScope({ incident, nameOf }: { incident: Incident; nameOf: (s: string) => string }) {
  if (incident.messageId) {
    return <Link to={`/messages/${incident.messageId}`}>Message {truncateMiddle(incident.messageId)}</Link>;
  }
  if (incident.laneId) {
    const [src = "", dst = ""] = incident.laneId.split("-");
    return (
      <Link to={`/messages?sourceSelector=${src}&destSelector=${dst}`}>
        {nameOf(src)} to {nameOf(dst)}
      </Link>
    );
  }
  if (incident.chainSelector) return <Link to={`/chains/${incident.chainSelector}`}>{nameOf(incident.chainSelector)}</Link>;
  return <span className="muted">Service-wide</span>;
}

export function IncidentsPage() {
  const search = useSearchState();
  const status = search.get("status");
  const severity = search.get("severity");
  const kind = search.get("kind");
  const chainSelector = search.get("chainSelector");
  const { list, nameOf } = useChainIndex();
  const pages = useCursorPages(search.params.toString());
  const incidents = useIncidents({
    status: (status || undefined) as IncidentStatus | undefined,
    severity: (severity || undefined) as Severity | undefined,
    kind: (kind || undefined) as IncidentKind | undefined,
    chainSelector: chainSelector || undefined,
    cursor: pages.cursor,
  });
  const columns: Column<Incident>[] = [
    { id: "severity", header: "Severity", sortValue: (i) => SEVERITIES.indexOf(i.severity), cell: (i) => <StatusPill value={i.severity} /> },
    { id: "status", header: "Status", sortValue: (i) => i.status, cell: (i) => <StatusPill value={i.status} /> },
    { id: "kind", header: "Kind", sortValue: (i) => i.kind, cell: (i) => humanize(i.kind) },
    { id: "scope", header: "Affects", cell: (i) => <IncidentScope incident={i} nameOf={nameOf} /> },
    { id: "opened", header: "Opened", sortValue: (i) => i.openedAt, cell: (i) => <RelativeTime iso={i.openedAt} /> },
    {
      id: "closed",
      header: "Resolved",
      sortValue: (i) => i.resolvedAt,
      cell: (i) =>
        i.resolvedAt ? (
          <>
            <RelativeTime iso={i.resolvedAt} /> <span className="muted small">{i.resolution === "expired" ? "expired, not fixed" : "cleared"}</span>
          </>
        ) : (
          <span className="muted">Open</span>
        ),
    },
  ];
  return (
    <>
      <PageHeader title="Incidents" description="Problems the service detected, open and resolved, with the evidence behind each one." />
      <FilterBar active={search.active} onReset={search.clear}>
        <SelectField
          label="Status"
          value={status}
          onChange={(v) => search.set("status", v)}
          options={INCIDENT_STATUSES.map((v) => ({ value: v, label: humanize(v) }))}
          allLabel="Any status"
        />
        <SelectField
          label="Severity"
          value={severity}
          onChange={(v) => search.set("severity", v)}
          options={SEVERITIES.map((s) => ({ value: s, label: humanize(s) }))}
          allLabel="Any severity"
        />
        <SelectField
          label="Kind"
          value={kind}
          onChange={(v) => search.set("kind", v)}
          options={INCIDENT_KINDS.map((k) => ({ value: k, label: humanize(k) }))}
          allLabel="Any kind"
        />
        <SelectField
          label="Chain"
          value={chainSelector}
          onChange={(v) => search.set("chainSelector", v)}
          options={list.map((c) => ({ value: c.selector, label: c.displayName }))}
          allLabel="All chains"
        />
      </FilterBar>
      <EntityTable
        label="Incidents"
        entity={{
          kind: "incident",
          header: "Incident",
          dataSource: (i) => i.dataSource,
          provenance: (i) => i.provenance,
          sortValue: (i) => i.title,
          identity: (i) => <Link to={`/incidents/${i.id}`}>{i.title}</Link>,
        }}
        columns={columns}
        rows={incidents.data?.items}
        rowKey={(i) => i.id}
        status={incidents.status}
        error={incidents.error}
        onRetry={() => void incidents.refetch()}
        fetching={incidents.isFetching && !incidents.isPending}
        rowTone={(i) => (i.status === "open" && i.severity === "critical" ? "crit" : undefined)}
        pagination={{
          page: pages.page,
          hasPrevious: pages.hasPrevious,
          hasNext: hasNextPage(incidents.data),
          onPrevious: pages.previous,
          onNext: () => pages.next(incidents.data?.nextCursor),
        }}
        empty={
          <EmptyRows
            title={search.active ? "No incidents match these filters" : "No incidents"}
            action={
              search.active ? (
                <button type="button" className="button" onClick={search.clear}>
                  Clear filters
                </button>
              ) : undefined
            }
          >
            {search.active ? "Widen the filters to see more." : "Nothing has been detected."}
          </EmptyRows>
        }
      />
    </>
  );
}
