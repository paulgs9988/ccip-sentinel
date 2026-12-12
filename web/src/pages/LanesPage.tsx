import { Link, useParams } from "react-router";
import { useAlertRules, useLanes } from "../api/queries";
import type { AlertRule, AlertThreshold, Lane, Ramp } from "../api/types";
import { useDocumentTitle } from "../app/hooks";
import { PageHeader } from "../app/Page";
import { ProvenanceBadge, Tag } from "../ui/Badge";
import { Panel } from "../ui/Card";
import { ChainRefLabel, EntityHeader } from "../ui/Entity";
import { formatAbsolute, formatDuration, formatInt } from "../ui/format";
import { CopyableHash } from "../ui/Hash";
import { KeyValueList } from "../ui/KeyValue";
import { RelativeTime } from "../ui/RelativeTime";
import { Empty, ErrorState, Loading } from "../ui/States";
import { DataTable, EmptyRows, EntityTable, type Column } from "../ui/Table";
import { LaneStatusCell, laneHealth } from "./LaneStatus";
import { MESSAGE_PRESETS, presetSearch, type MessagePreset } from "./MessagePresetPage";

function laneLabel(lane: Lane) {
  return (
    <span className="lane">
      <ChainRefLabel chain={lane.source} />
      <span className="lane__arrow" aria-label="to">
        →
      </span>
      <ChainRefLabel chain={lane.dest} />
    </span>
  );
}

function bounded(value: { count: number; lowerBound: boolean }) {
  return `${value.lowerBound ? "at least " : ""}${formatInt(value.count)}`;
}

export function LanesPage() {
  const lanes = useLanes();
  const columns: Column<Lane>[] = [
    { id: "source", header: "Source", sortValue: (l) => l.source.selector, cell: (l) => <ChainRefLabel chain={l.source} /> },
    { id: "dest", header: "Destination", sortValue: (l) => l.dest.selector, cell: (l) => <ChainRefLabel chain={l.dest} /> },
    {
      id: "versions",
      header: "Versions",
      cell: (l) =>
        l.versions.length ? (
          <span className="cluster">{l.versions.map((v) => <Tag key={v}>CCIP {v}</Tag>)}</span>
        ) : (
          <span className="muted">No known ramp</span>
        ),
    },
    { id: "health", header: "Contract health", sortValue: (l) => laneHealth(l), cell: (l) => <LaneStatusCell lane={l} /> },
    { id: "messages", header: "Messages", align: "end", sortValue: (l) => l.counts.messages, cell: (l) => <span className="num">{formatInt(l.counts.messages)}</span> },
    { id: "pending", header: "Not executed", align: "end", sortValue: (l) => l.counts.notExecuted, cell: (l) => <span className="num">{formatInt(l.counts.notExecuted)}</span> },
    { id: "delayed", header: "Delayed", align: "end", sortValue: (l) => l.counts.delayed.count, cell: (l) => <span className="num">{bounded(l.counts.delayed)}</span> },
    { id: "failed", header: "Failed", align: "end", sortValue: (l) => l.counts.failed, cell: (l) => <span className="num">{formatInt(l.counts.failed)}</span> },
    { id: "p50", header: "p50", align: "end", sortValue: (l) => l.counts.endToEnd?.p50, cell: (l) => <span className="num">{formatDuration(l.counts.endToEnd?.p50)}</span> },
    { id: "p95", header: "p95", align: "end", sortValue: (l) => l.counts.endToEnd?.p95, cell: (l) => <span className="num">{formatDuration(l.counts.endToEnd?.p95)}</span> },
  ];
  return (
    <>
      <PageHeader title="Lanes" description="Every known source-to-destination lane, its ramps and contract gates, and its message counts and end-to-end latency over the last 24 hours." />
      <EntityTable
        label="Lanes"
        entity={{
          kind: "lane",
          header: "Lane",
          dataSource: (l) => l.dataSource,
          identity: (l) => <Link to={`/lanes/${l.id}`}><code className="code">{l.id}</code></Link>,
        }}
        columns={columns}
        rows={lanes.data?.items}
        rowKey={(l) => l.id}
        status={lanes.status}
        error={lanes.error}
        onRetry={() => void lanes.refetch()}
        fetching={lanes.isFetching && !lanes.isPending}
        rowTone={(l) => (laneHealth(l) === "cursed" || laneHealth(l) === "disabled" ? "crit" : laneHealth(l) === "unknown" ? "warn" : undefined)}
        empty={<EmptyRows title="No lanes">Lanes appear once a ramp is discovered or a message event is stored.</EmptyRows>}
      />
    </>
  );
}

type GateName = keyof NonNullable<Ramp["status"]>["gates"];
interface GateRow {
  name: GateName;
  label: string;
  meaning: string;
  value: boolean | null;
  blocksWhen: boolean;
}

const GATES: Record<GateName, Omit<GateRow, "name" | "value">> = {
  enabled: { label: "Ramp configuration", meaning: "The ramp must have this remote chain enabled in its own configuration.", blocksWhen: false },
  feeQuoterEnabled: { label: "FeeQuoter configuration", meaning: "The OnRamp's FeeQuoter must enable the destination before a send can be priced.", blocksWhen: false },
  cursed: { label: "Remote-chain curse", meaning: "The ramp's RMN contract must not report a curse on the remote chain.", blocksWhen: true },
  globallyCursed: { label: "Ramp global curse", meaning: "The ramp's RMN contract must not report a global curse.", blocksWhen: true },
  routerCursed: { label: "Router global curse", meaning: "The contract consulted by the Router must not report a global curse.", blocksWhen: true },
};

function unreadReason(ramp: Ramp): string {
  if (!ramp.supported) return `The ramp is unsupported (${(ramp.unsupportedReason ?? "unknown reason").replaceAll("_", " ")}).`;
  if (!ramp.confirmed) return "The ramp is not confirmed at a final block yet.";
  if (!ramp.active) return "The Router no longer names this ramp for the lane.";
  return "No status reading was reported. The remote chain may not be watched, the pair may be inactive or unconfirmed, or the contracts may not have been readable.";
}

function gateRows(ramp: Ramp, role: "OnRamp" | "OffRamp"): GateRow[] {
  const names: GateName[] = role === "OnRamp"
    ? ["enabled", "feeQuoterEnabled", "cursed", "globallyCursed", "routerCursed"]
    : ["enabled", "cursed", "globallyCursed", "routerCursed"];
  return names.map((name) => ({ name, ...GATES[name], value: ramp.status?.gates[name] ?? null }));
}

function GateValue({ row, reason }: { row: GateRow; reason: string }) {
  if (row.value === null) return <span className="stack-tight"><Tag tone="warn">Unknown</Tag><span className="small">{reason}</span></span>;
  const blocks = row.value === row.blocksWhen;
  const label = row.name === "enabled" || row.name === "feeQuoterEnabled" ? (row.value ? "Enabled" : "Disabled") : row.value ? "Cursed" : "Not cursed";
  return <span aria-label={`${label}; ${blocks ? "blocks lane" : "does not block lane"}`}><Tag tone={blocks ? "crit" : "ok"}>{label}</Tag></span>;
}

function RampGates({ ramp, role }: { ramp: Ramp; role: "OnRamp" | "OffRamp" }) {
  const status = ramp.status;
  const reason = status?.unknownReason ?? unreadReason(ramp);
  const columns: Column<GateRow>[] = [
    { id: "meaning", header: "What it means", cell: (g) => g.meaning },
    { id: "value", header: "Last value", cell: (g) => <GateValue row={g} reason={reason} /> },
    {
      id: "read",
      header: "Read at",
      cell: () => status?.blockNumber !== null && status?.blockNumber !== undefined ? (
        <span className="stack-tight">
          <span>Block <span className="num">{String(status.blockNumber)}</span></span>
          {status.checkedAt ? <><RelativeTime iso={status.checkedAt} focusable /><span className="muted small">{formatAbsolute(status.checkedAt)}</span></> : <span className="muted">Time not reported</span>}
        </span>
      ) : <span className="muted">Never read</span>,
    },
  ];
  return (
    <Panel
      title={<span className="cluster"><span>{role}</span><CopyableHash value={ramp.address} label={`${role} address`} />{ramp.typeAndVersion ? <Tag>{ramp.typeAndVersion}</Tag> : null}</span>}
    >
      {status ? (
        <p className="cluster small">
          <Tag tone={status.enabled === "enabled" ? "ok" : status.enabled === "disabled" ? "crit" : "warn"}>Configuration: {status.enabled}</Tag>
          <Tag tone={status.cursed === "not_cursed" ? "ok" : status.cursed === "cursed" ? "crit" : "warn"}>Curse: {status.cursed.replaceAll("_", " ")}</Tag>
          <ProvenanceBadge provenance={status.provenance} rule={status.rule} />
        </p>
      ) : null}
      <DataTable label={`${role} ${ramp.address} gates`} columns={columns} rows={gateRows(ramp, role)} rowKey={(g) => g.name} status="success" empty={<Empty title="No gates" />} rowTone={(g) => g.value === null ? "warn" : g.value === g.blocksWhen ? "crit" : undefined} />
    </Panel>
  );
}

function effectiveThreshold(rule: AlertRule | undefined, name: AlertThreshold["name"], laneId: string) {
  return rule?.thresholds.find((t) => t.name === name && t.laneId === laneId) ?? rule?.thresholds.find((t) => t.name === name && t.laneId === null && t.chainSelector === null);
}

function LaneThresholds({ lane, rules }: { lane: Lane; rules: AlertRule[] }) {
  const delayed = rules.find((r) => r.kind === "messages_delayed");
  const failed = rules.find((r) => r.kind === "executions_failed");
  const commit = rules.find((r) => r.kind === "commit_unexecuted");
  const entries = [
    ["Delayed after", effectiveThreshold(delayed, "delayedAfter", lane.id), delayed, "A ready message is flagged delayed after this long without execution."],
    ["Stalled after", effectiveThreshold(delayed, "stalledAfter", lane.id), delayed, "A ready message is flagged stalled after this long without execution."],
    ["Delay lookback", effectiveThreshold(delayed, "delayedLookback", lane.id), delayed, "The delayed-message rule evaluates ready messages no older than this."],
    ["Failure age", effectiveThreshold(failed, "failedAfter", lane.id), failed, "A failed execution must remain unfollowed for this long before its rule finds it."],
    ["Failure lookback", effectiveThreshold(failed, "failedLookback", lane.id), failed, "The failed-execution rule evaluates failures no older than this."],
    ["Commit execution budget", effectiveThreshold(commit, "commitExecutionBudget", lane.id), commit, "A 1.6 committed sequence is allowed this long for an execution attempt."],
    ["Commit lookback", effectiveThreshold(commit, "commitLookback", lane.id), commit, "The unexecuted-commit rule evaluates roots no older than this."],
  ] as const;
  return (
    <KeyValueList
      columns={2}
      items={entries.map(([label, threshold, rule, hint]) => ({
        label,
        value: threshold ? <span className="cluster"><span>{formatDuration(threshold.seconds)}</span>{rule?.enabled === false ? <Tag tone="neutral">Rule disabled; not applied</Tag> : null}</span> : <span className="muted">Not reported</span>,
        hint: <>{hint}{threshold?.laneId ? " Lane override." : ""}</>,
      }))}
    />
  );
}

export function LaneDetailPage() {
  const { laneId = "" } = useParams();
  const lanes = useLanes();
  const alertRules = useAlertRules();
  const lane = lanes.data?.items.find((l) => l.id === laneId);
  useDocumentTitle(lane ? `Lane ${lane.id}` : "Lane");
  if (lanes.isPending) return <Loading label="Loading lane" />;
  if (lanes.isError) return <ErrorState error={lanes.error} onRetry={() => void lanes.refetch()} context="Lane" />;
  if (!lane) return <Empty title="Lane not found">No lane with id <code className="code">{laneId}</code> was returned by the service.</Empty>;
  const laneQuery = `sourceSelector=${lane.source.selector}&destSelector=${lane.dest.selector}`;
  const presetLink = (preset: MessagePreset) => `/messages/${preset}?${presetSearch(laneQuery, preset)}`;
  const links: [string, string][] = [
    ["All", `/messages?${laneQuery}`],
    ["Not executed", presetLink("pending")],
    [MESSAGE_PRESETS.delayed.title.replace(" messages", ""), presetLink("delayed")],
    [MESSAGE_PRESETS.failed.title.replace(" messages", ""), presetLink("failed")],
  ];
  return (
    <>
      <EntityHeader kind="lane" dataSource={lane.dataSource} title={laneLabel(lane)} eyebrow={<Link to="/lanes">Lanes</Link>} status={<LaneStatusCell lane={lane} />}>
        <span className="cluster"><code className="code">{lane.id}</code>{lane.versions.map((v) => <Tag key={v}>CCIP {v}</Tag>)}</span>
      </EntityHeader>
      <Panel title="Message views">
        <nav aria-label="Messages on this lane" className="cluster">{links.map(([label, to]) => <Link key={label} className="button button--quiet" to={to}>{label}</Link>)}</nav>
      </Panel>
      <div className="grid grid--2">
        <Panel title={`Counts in the last ${formatDuration(lane.counts.windowSeconds)}`}>
          <KeyValueList columns={2} items={[
            { label: "Messages", value: formatInt(lane.counts.messages) },
            { label: "Not executed", value: formatInt(lane.counts.notExecuted) },
            { label: "Delayed", value: bounded(lane.counts.delayed), hint: lane.counts.delayed.lowerBound ? "Lower bound: some messages could not be judged or the scan limit was reached." : undefined },
            { label: "Failed", value: formatInt(lane.counts.failed) },
            { label: "End-to-end p50", value: formatDuration(lane.counts.endToEnd?.p50) },
            { label: "End-to-end p95", value: formatDuration(lane.counts.endToEnd?.p95) },
          ]} />
        </Panel>
        <Panel title="Thresholds in effect">
          {alertRules.isPending ? <Loading label="Loading lane thresholds" /> : alertRules.isError ? <ErrorState error={alertRules.error} onRetry={() => void alertRules.refetch()} context="Lane thresholds" /> : <LaneThresholds lane={lane} rules={alertRules.data.rules} />}
        </Panel>
      </div>
      {lane.onRamps.map((r) => <RampGates key={`on-${r.address}`} ramp={r} role="OnRamp" />)}
      {lane.offRamps.map((r) => <RampGates key={`off-${r.address}`} ramp={r} role="OffRamp" />)}
      {lane.onRamps.length + lane.offRamps.length === 0 ? <Empty title="No ramps known">The lane exists because messages were stored, but no serving ramp is known.</Empty> : null}
    </>
  );
}
