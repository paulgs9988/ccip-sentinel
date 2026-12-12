import { Link } from "react-router";
import { useAlertRules } from "../api/queries";
import type { AlertChannel, AlertRule, AlertRuleKind, AlertThreshold, Severity } from "../api/types";
import { PageHeader } from "../app/Page";
import { Tag } from "../ui/Badge";
import { Panel } from "../ui/Card";
import { formatDuration, humanize } from "../ui/format";
import { ErrorState, Loading } from "../ui/States";
import { StatusPill } from "../ui/StatusPill";
import { DataTable, EmptyRows, type Column } from "../ui/Table";

interface RuleText {
  watches: string;
  severity: Severity | "warning → critical";
}

const RULE_TEXT: Record<AlertRuleKind, RuleText> = {
  messages_delayed: {
    watches: "Ready messages that remain unexecuted past the lane's delay threshold; severity becomes critical once any is stalled.",
    severity: "warning → critical",
  },
  executions_failed: {
    watches: "Destination OffRamp failures that have stood for the configured age without a later successful execution.",
    severity: "warning",
  },
  commit_unexecuted: {
    watches: "CCIP 1.6 committed sequence numbers that still have no execution attempt after their execution budget.",
    severity: "warning",
  },
  finality_stalled: {
    watches: "Tag-finality chains whose recorded finalized block time trails the recorded head by too much.",
    severity: "critical",
  },
  head_stalled: {
    watches: "Live chains whose recorded head block time has stopped advancing for longer than configured.",
    severity: "warning",
  },
  lane_cursed: {
    watches: "A remote-chain or global curse reported by either watched side of a lane.",
    severity: "critical",
  },
  lane_disabled: {
    watches: "A ramp or FeeQuoter configuration gate that disables either watched side of a lane.",
    severity: "info",
  },
};

function SeverityValue({ value }: { value: RuleText["severity"] }) {
  if (value === "warning → critical") {
    return <span className="cluster"><StatusPill value="warning" /><span aria-label="escalates to">→</span><StatusPill value="critical" /></span>;
  }
  return <StatusPill value={value} />;
}

function ThresholdScope({ threshold }: { threshold: AlertThreshold }) {
  if (threshold.laneId) return <Link to={`/lanes/${threshold.laneId}`}>Lane <code className="code">{threshold.laneId}</code></Link>;
  if (threshold.chainSelector) return <Link to={`/chains/${threshold.chainSelector}`}>Chain <code className="code">{threshold.chainSelector}</code></Link>;
  return <span>Default</span>;
}

function Thresholds({ rule }: { rule: AlertRule }) {
  if (rule.thresholds.length === 0) return <span className="muted">No numeric thresholds</span>;
  return (
    <ul className="plain-list stack-tight">
      {rule.thresholds.map((t, i) => (
        <li key={`${t.name}-${t.laneId ?? t.chainSelector ?? "default"}-${i}`}>
          <code className="code">{t.name}</code>: <strong>{t.name === "headStallAfter" && t.seconds === 0 ? "Off" : formatDuration(t.seconds)}</strong> <span className="muted">(<ThresholdScope threshold={t} />)</span>
          {t.name === "headStallAfter" && t.seconds === 0 ? <Tag tone="neutral">Off for this chain</Tag> : null}
        </li>
      ))}
    </ul>
  );
}

function Channels({ channels }: { channels: AlertChannel[] }) {
  const columns: Column<AlertChannel>[] = [
    { id: "type", header: "Type", cell: (c) => humanize(c.type) },
    { id: "severity", header: "Minimum severity", cell: (c) => <StatusPill value={c.minSeverity} /> },
    { id: "sources", header: "Data sources", cell: (c) => <span className="cluster">{c.dataSources.map((s) => <Tag key={s}>{humanize(s)}</Tag>)}</span> },
    { id: "kinds", header: "Incident kinds", cell: (c) => c.kinds.length ? <span className="cluster">{c.kinds.map((k) => <Tag key={k}>{humanize(k)}</Tag>)}</span> : <span>Every kind</span> },
  ];
  return <DataTable label="Alert delivery channels" columns={columns} rows={channels} rowKey={(c) => c.name} status="success" empty={<EmptyRows title="No delivery channels">Incidents are evaluated, but no delivery channel is configured.</EmptyRows>} />;
}

export function AlertRulesPage() {
  const rules = useAlertRules();
  if (rules.isPending) return <Loading label="Loading alert rules" />;
  if (rules.isError) return <ErrorState error={rules.error} onRetry={() => void rules.refetch()} context="Alert rules" />;
  const columns: Column<AlertRule>[] = [
    { id: "rule", header: "Rule", sortValue: (r) => r.kind, cell: (r) => <strong>{humanize(r.kind)}</strong> },
    { id: "enabled", header: "Evaluation", sortValue: (r) => r.enabled, cell: (r) => <StatusPill value={r.enabled ? "enabled" : "disabled"} tone={r.enabled ? "ok" : "neutral"} /> },
    { id: "watches", header: "What it watches", cell: (r) => RULE_TEXT[r.kind].watches },
    { id: "severity", header: "Severity", cell: (r) => <SeverityValue value={RULE_TEXT[r.kind].severity} /> },
    { id: "thresholds", header: "Thresholds", cell: (r) => <Thresholds rule={r} /> },
    { id: "incidents", header: <span className="visually-hidden">Incidents</span>, cell: (r) => <Link to={`/incidents?kind=${r.kind}`}>Incidents of this kind</Link> },
  ];
  return (
    <>
      <PageHeader title="Alert rules" description="The rules this service evaluates, their configured thresholds and built-in severities, and the channels that deliver incident transitions. Severity is fixed by rule kind. Configuration is read-only here." />
      <Panel title="Evaluated rules" flush>
        <DataTable
          label="Alert rules"
          columns={columns}
          rows={rules.data.rules}
          rowKey={(r) => r.kind}
          status="success"
          rowTone={(r) => r.enabled ? undefined : "neutral"}
          empty={<EmptyRows title="No alert rules configured">The service returned no evaluator rules.</EmptyRows>}
        />
      </Panel>
      <Panel title="Delivery channels" flush>
        <Channels channels={rules.data.channels} />
      </Panel>
    </>
  );
}
