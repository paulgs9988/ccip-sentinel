import { Link, useParams } from "react-router";
import { useIncident } from "../api/queries";
import type { Evidence } from "../api/types";
import { useChainIndex, useDocumentTitle } from "../app/hooks";
import { Panel } from "../ui/Card";
import { EntityHeader } from "../ui/Entity";
import { humanize } from "../ui/format";
import { KeyValueList } from "../ui/KeyValue";
import { RelativeTime } from "../ui/RelativeTime";
import { Empty, ErrorState, Loading } from "../ui/States";
import { StatusPill } from "../ui/StatusPill";
import { IncidentScope } from "./IncidentsPage";

/** Maps an API resource link from evidence onto the dashboard view of the same thing. */
export function evidenceRoute(href: string): { internal: string } | { external: string } | null {
  const api = href.match(/^\/api\/v1\/(chains|messages|incidents|reorgs|providers|sync)(\/[^?#]*)?(\?[^#]*)?$/);
  if (api) return { internal: `/${api[1]}${api[2] ?? ""}${api[3] ?? ""}` };
  if (/^https?:\/\//.test(href)) return { external: href };
  return null;
}

export function EvidenceValue({ item }: { item: Evidence }) {
  const route = item.href ? evidenceRoute(item.href) : null;
  if (route && "internal" in route) return <Link to={route.internal}>{item.value}</Link>;
  if (route && "external" in route)
    return (
      <a href={route.external} target="_blank" rel="noreferrer noopener">
        {item.value}
      </a>
    );
  return <span className="break">{item.value}</span>;
}

export function IncidentDetailPage() {
  const { incidentId = "" } = useParams();
  const incident = useIncident(incidentId);
  const { nameOf } = useChainIndex();
  useDocumentTitle(incident.data?.title ?? "Incident");
  if (incident.isPending) return <Loading label="Loading incident" />;
  if (incident.isError) return <ErrorState error={incident.error} onRetry={() => void incident.refetch()} context="Incident" />;
  const i = incident.data;
  return (
    <>
      <EntityHeader
        kind="incident"
        dataSource={i.dataSource}
        provenance={i.provenance}
        title={i.title}
        eyebrow={<Link to="/incidents">Incidents</Link>}
        status={
          <>
            <StatusPill value={i.severity} /> <StatusPill value={i.status} />
          </>
        }
      >
        <p className="page-description">{i.summary}</p>
      </EntityHeader>
      <div className="grid grid--2">
        <Panel title="Details">
          <KeyValueList
            items={[
              { label: "Id", value: <code className="code">{i.id}</code> },
              { label: "Kind", value: humanize(i.kind) },
              { label: "Affects", value: <IncidentScope incident={i} nameOf={nameOf} /> },
              { label: "Opened", value: <RelativeTime iso={i.openedAt} focusable /> },
              { label: "Last update", value: <RelativeTime iso={i.updatedAt} focusable /> },
              { label: "Resolved", value: i.resolvedAt ? <RelativeTime iso={i.resolvedAt} focusable /> : "Still open" },
              {
                label: "Resolution",
                value:
                  i.resolution === "expired"
                    ? "Expired: the evidence aged out of the rule's lookback; nothing is known to have been fixed"
                    : i.resolution === "cleared"
                      ? "Cleared: the condition no longer holds"
                      : "–",
              },
            ]}
          />
        </Panel>
        <Panel title="Evidence">
          {i.evidence.length ? (
            <KeyValueList items={i.evidence.map((e) => ({ label: e.label, value: <EvidenceValue item={e} /> }))} />
          ) : (
            <Empty title="No evidence attached">The incident was raised without supporting facts.</Empty>
          )}
        </Panel>
      </div>
    </>
  );
}
