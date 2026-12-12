import type { ReactNode } from "react";
import { Link, useParams } from "react-router";
import { useMessage } from "../api/queries";
import { assessmentText } from "./shared";
import type { EventRow, Latency, MessageDetail, TimelineEntry, TimelineKind } from "../api/types";
import { useDocumentTitle } from "../app/hooks";
import { ProvenanceBadge, Tag } from "../ui/Badge";
import { Panel } from "../ui/Card";
import { ChainRefLabel, EntityHeader } from "../ui/Entity";
import { formatDuration, formatInt, humanize, truncateMiddle } from "../ui/format";
import { CopyableHash } from "../ui/Hash";
import { KeyValueList } from "../ui/KeyValue";
import { RelativeTime } from "../ui/RelativeTime";
import { ErrorState, Loading } from "../ui/States";
import { StatusPill, toneOf } from "../ui/StatusPill";
import { DataTable, EmptyRows, type Column } from "../ui/Table";
import { Timeline, type TimelineItem } from "../ui/Timeline";

const KIND_LABEL: Record<TimelineKind, string> = {
  send: "Sent on source chain",
  source_finality: "Source finality reached",
  commit: "Committed on destination chain",
  verification: "Off-chain verification (not observable)",
  execution: "Execution on destination chain",
};

// A policy's source is absent for a chain the answering process is not
// configured for.
function policySourceText(source: "preset" | "configured" | undefined): string {
  if (source === "preset") return "built-in preset";
  if (source === "configured") return "set by the operator";
  return "source not reported";
}

function chainName(m: MessageDetail, selector: string | undefined): string {
  if (!selector) return "";
  if (selector === m.source.selector) return m.source.displayName ?? selector;
  if (selector === m.dest.selector) return m.dest.displayName ?? selector;
  return selector;
}

function ruleInputs(t: TimelineEntry): { label: string; value: ReactNode }[] {
  const r = t.sourceReady;
  if (!r) return [];
  const f = r.inputs.requestedFinality;
  return [
    { label: "Send block", value: <span className="num">{formatInt(r.inputs.sendBlockNumber)}</span> },
    { label: "Requested finality", value: f.mode === "depth" ? `${formatInt(f.depth)} blocks` : humanize(f.mode) },
    { label: "Condition met", value: r.readyBy ? humanize(r.readyBy) : "Not yet" },
    { label: "Recorded block", value: r.readyBlockNumber !== null ? <span className="num">{formatInt(r.readyBlockNumber)}</span> : "–" },
    {
      label: "Finality policy",
      value: `${humanize(r.inputs.finalityPolicy.mode)} (${policySourceText(r.inputs.finalityPolicy.source)})`,
    },
    { label: "Source chain time", value: r.readyHeadTime ? <RelativeTime iso={r.readyHeadTime} focusable /> : "–" },
    { label: "Service time", value: r.readyObservedAt ? <RelativeTime iso={r.readyObservedAt} focusable /> : "–" },
    { label: "Seen happening", value: readinessText(r) },
  ];
}

/** Says in words whether the readiness time is exact or only an upper bound (ARCHITECTURE.md 22.3). */
export function readinessText(r: NonNullable<TimelineEntry["sourceReady"]>): string {
  if (!r.ready) return "Not ready yet";
  return r.witnessed
    ? "Witnessed: the service saw the message become ready"
    : "Not witnessed: already ready when the service looked, so the time is an upper bound";
}

/** A latency with its provenance; an inferred one names its rule (ARCHITECTURE.md 28.3). */
function LatencyValue({ latency }: { latency: Latency }) {
  return (
    <span className="cluster" data-latency-provenance={latency.provenance}>
      <span>
        {latency.lowerBound ? "at least " : ""}
        {formatDuration(latency.seconds)}
      </span>
      <ProvenanceBadge provenance={latency.provenance} rule={latency.rule ?? undefined} />
      {latency.rule ? <code className="code">{latency.rule}</code> : null}
    </span>
  );
}

function timelineItems(m: MessageDetail): TimelineItem[] {
  return m.timeline.map((t, i) => ({
    id: `${t.kind}-${i}`,
    title: KIND_LABEL[t.kind],
    // canonical is null for the entries that are not event rows (ARCHITECTURE.md 23.4); only false means reorged out.
    tone: t.canonical === false ? "warn" : t.status === "not_observable" ? "neutral" : toneOf(t.status),
    statusLabel: t.canonical === false ? `${humanize(t.status)}, reorged out` : humanize(t.status),
    meta: (
      <>
        {t.provenance ? <ProvenanceBadge provenance={t.provenance} rule={t.sourceReady?.rule} /> : <Tag>Not observable</Tag>}
        {t.sourceReady?.ready ? <Tag tone={t.sourceReady.witnessed ? "neutral" : "warn"}>{t.sourceReady.witnessed ? "Witnessed" : "Not witnessed, upper bound"}</Tag> : null}
        {t.anomaly ? <Tag tone="warn">Not counted: {humanize(t.anomaly)}</Tag> : null}
        {t.at ? <RelativeTime iso={t.at} focusable /> : null}
      </>
    ),
    children: (
      <>
        <p>{t.detail}</p>
        {t.ref ? (
          <p className="timeline__ref">
            {chainName(m, t.ref.chainSelector)}, block <span className="num">{formatInt(t.ref.blockNumber)}</span> log {t.ref.logIndex}, transaction{" "}
            <CopyableHash value={t.ref.txHash} label={`${KIND_LABEL[t.kind].toLowerCase()} transaction hash`} />
            {t.final === false ? <span className="muted"> (not final)</span> : null}
          </p>
        ) : null}
        {t.sourceReady ? (
          <details className="rule">
            <summary>
              Rule <code className="code">{t.sourceReady.rule}</code>
            </summary>
            <KeyValueList items={ruleInputs(t)} />
          </details>
        ) : null}
      </>
    ),
  }));
}

function Expectations({ m }: { m: MessageDetail }) {
  const e = m.expectations;
  const d = e.inputs.destination;
  const when = (iso: string | null) => (iso ? <RelativeTime iso={iso} focusable /> : "–");
  const base =
    e.base === null ? (
      "–"
    ) : (
      <>
        {when(e.base)} {e.baseWitnessed ? "(witnessed)" : "(not witnessed: an upper bound, the message may have waited longer)"}
      </>
    );
  return (
    <div className="expectations">
      <h3 className="subhead">Lateness</h3>
      <KeyValueList
        items={[
          { label: "Assessment", value: assessmentText(e.reason) },
          { label: "Clock started", value: base },
          { label: "Execution due", value: when(e.executionDue) },
          { label: "Stalled at", value: when(e.stalledAt) },
          {
            label: "Thresholds",
            value: `${formatDuration(e.inputs.delayedAfterSeconds)} delayed, ${formatDuration(e.inputs.stalledAfterSeconds)} stalled`,
          },
          { label: "Destination", value: d.indexed ? humanize(d.status ?? "unknown") : "Not indexed" },
          { label: "Destination seen until", value: d.seenUntil ? when(d.seenUntil) : "Cannot say" },
          {
            label: "Destination coverage",
            value: (
              <>
                {d.coverageFrom ? when(d.coverageFrom) : "Unknown"}
                {d.catchingUp ? " (catching up)" : null}
                {d.incomplete ? " (a known hole in the record of executions)" : null}
              </>
            ),
          },
          {
            label: "Rule",
            value: (
              <>
                <ProvenanceBadge provenance={e.provenance} rule={e.rule} /> <code className="code">{e.rule}</code>
              </>
            ),
          },
        ]}
      />
    </div>
  );
}

export function MessageDetailPage() {
  const { messageId = "" } = useParams();
  const message = useMessage(messageId);
  useDocumentTitle(`Message ${truncateMiddle(messageId)}`);
  if (message.isPending) return <Loading label="Loading message" />;
  if (message.isError) return <ErrorState error={message.error} onRetry={() => void message.refetch()} context="Message" />;
  const m = message.data;

  const eventColumns: Column<EventRow>[] = [
    { id: "event", header: "Event", cell: (e) => <code className="code">{e.eventName}</code> },
    { id: "chain", header: "Chain", cell: (e) => chainName(m, e.chainSelector) },
    { id: "block", header: "Block", align: "end", sortValue: (e) => e.blockNumber, cell: (e) => <span className="num">{formatInt(e.blockNumber)}</span> },
    { id: "log", header: "Log", align: "end", cell: (e) => <span className="num">{e.logIndex}</span> },
    { id: "tx", header: "Transaction", cell: (e) => <CopyableHash value={e.txHash} label="event transaction hash" /> },
    { id: "blockHash", header: "Block hash", cell: (e) => <CopyableHash value={e.blockHash} label="event block hash" /> },
    { id: "contract", header: "Contract", cell: (e) => <CopyableHash value={e.contract} label="contract address" /> },
    {
      id: "canonical",
      header: "Canonical",
      cell: (e) => (e.canonical ? <StatusPill value="canonical" tone="ok" label="Canonical" /> : <StatusPill value="orphaned" tone="warn" label="Reorged out" />),
    },
    { id: "final", header: "Final", cell: (e) => (e.final ? "Yes" : "No") },
  ];

  return (
    <>
      <EntityHeader
        kind="message"
        dataSource={m.dataSource}
        provenance={m.stateProvenance}
        title={<span className="code">{truncateMiddle(m.messageId, 10, 8)}</span>}
        eyebrow={<Link to="/messages">Messages</Link>}
        status={
          <span className="cluster">
            <StatusPill value={m.state} />
            {m.flags.map((f) => (
              <Tag key={f} tone={f === "stalled" ? "crit" : "warn"}>
                {humanize(f)}
              </Tag>
            ))}
          </span>
        }
      >
        <span className="lane">
          <ChainRefLabel chain={m.source} />
          <span className="lane__arrow" aria-label="to">
            →
          </span>
          <ChainRefLabel chain={m.dest} />
        </span>
      </EntityHeader>
      <div className="grid grid--detail">
        <Panel title="Lifecycle">
          <Timeline items={timelineItems(m)} label="Message lifecycle" />
          <Expectations m={m} />
        </Panel>
        <Panel title="Message">
          <KeyValueList
            items={[
              { label: "Message id", value: <CopyableHash value={m.messageId} label="message id" full /> },
              { label: "Lane", value: <Link to={`/lanes/${m.laneId}`}><code className="code">{m.laneId}</code></Link> },
              { label: "Version", value: `CCIP ${m.version}` },
              { label: "Sequence", value: m.sequenceNumber !== null ? <span className="num">{formatInt(m.sequenceNumber)}</span> : "Unknown" },
              { label: "Sender", value: m.sender ? <CopyableHash value={m.sender} label="sender address" /> : <span className="muted">Send not observed</span> },
              { label: "Receiver", value: m.receiver ? <CopyableHash value={m.receiver} label="receiver address" /> : <span className="muted">Unknown</span> },
              { label: "Sent", value: m.sentAt ? <RelativeTime iso={m.sentAt} focusable /> : <span className="muted">Not observed</span> },
              {
                label: "Source transaction",
                value: m.send ? <CopyableHash value={m.send.txHash} label="source transaction hash" /> : <span className="muted">Not observed</span>,
              },
              {
                label: "Destination transaction",
                value: m.execution ? <CopyableHash value={m.execution.txHash} label="destination transaction hash" /> : <span className="muted">Not executed yet</span>,
              },
              {
                label: "Attempts",
                value: <span className="num">{m.failedAttempts ? `${formatInt(m.attempts)} (${formatInt(m.failedAttempts)} failed)` : formatInt(m.attempts)}</span>,
              },
              {
                label: "End to end",
                value: m.latency.endToEnd ? formatDuration(m.latency.endToEnd.seconds) : "–",
              },
              {
                label: "Source finality",
                value: m.latency.sourceFinality ? (
                  <LatencyValue latency={m.latency.sourceFinality} />
                ) : m.sourceReady?.ready && !m.sourceReady.witnessed ? (
                  "Not measured: readiness not witnessed"
                ) : (
                  "–"
                ),
              },
              {
                label: "Ready to executed",
                value: m.latency.executionAfterReady ? <LatencyValue latency={m.latency.executionAfterReady} /> : "–",
              },
              ...(m.sendDetails
                ? [
                    {
                      label: "Fee",
                      value: (
                        <>
                          <span className="num">{m.sendDetails.feeAmount}</span> base units of <CopyableHash value={m.sendDetails.feeToken} label="fee token address" />
                        </>
                      ),
                    },
                    { label: "Data", value: m.sendDetails.payloadLength !== null ? `${formatInt(m.sendDetails.payloadLength)} bytes` : "Unknown" },
                    {
                      label: "Token transfers",
                      value: m.sendDetails.tokenTransfers.length ? (
                        <ul className="plain-list">
                          {m.sendDetails.tokenTransfers.map((t, i) => (
                            <li key={i}>
                              <span className="num">{t.amount}</span> of <CopyableHash value={t.destToken} label="token address" />
                            </li>
                          ))}
                        </ul>
                      ) : (
                        "None"
                      ),
                    },
                  ]
                : []),
              ...(m.anomalies.length ? [{ label: "Anomalies", value: m.anomalies.map(humanize).join(", ") }] : []),
              { label: "Updated", value: <RelativeTime iso={m.updatedAt} focusable /> },
            ]}
          />
        </Panel>
      </div>
      <Panel title="On-chain events" flush>
        <DataTable
          label="On-chain events"
          columns={eventColumns}
          rows={m.events}
          rowKey={(e) => `${e.chainSelector}/${e.blockHash}/${e.logIndex}/${e.rootIndex ?? ""}`}
          status="success"
          rowTone={(e) => (e.canonical ? undefined : "warn")}
          empty={<EmptyRows title="No events recorded" />}
        />
      </Panel>
    </>
  );
}
