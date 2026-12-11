import { Link, useParams } from "react-router";
import { useMessage } from "../api/queries";
import type { EventRef, MessageDetail, TimelineEntry } from "../api/types";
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
import { EvidenceValue } from "./IncidentDetailPage";

const STAGE_LABEL: Record<TimelineEntry["stage"], string> = {
  sent: "Sent on source chain",
  source_finalized: "Source block finalized",
  committed: "Committed on destination chain",
  executed: "Executed on destination chain",
};

function chainName(m: MessageDetail, selector: string | undefined): string {
  if (!selector) return "";
  if (selector === m.source.selector) return m.source.displayName;
  if (selector === m.dest.selector) return m.dest.displayName;
  return selector;
}

function timelineItems(m: MessageDetail): TimelineItem[] {
  return m.timeline.map((t) => ({
    id: t.stage,
    title: STAGE_LABEL[t.stage],
    tone: toneOf(t.status),
    statusLabel: humanize(t.status),
    meta: (
      <>
        <ProvenanceBadge provenance={t.provenance} rule={t.rule?.id} />
        {t.at ? <RelativeTime iso={t.at} focusable /> : null}
      </>
    ),
    children: (
      <>
        <p>{t.detail}</p>
        {t.txHash || t.blockNumber !== undefined ? (
          <p className="timeline__ref">
            {chainName(m, t.chainSelector)}
            {t.blockNumber !== undefined ? (
              <>
                , block <span className="num">{formatInt(t.blockNumber)}</span>
                {t.logIndex !== undefined ? <> log {t.logIndex}</> : null}
              </>
            ) : null}
            {t.txHash ? (
              <>
                , transaction <CopyableHash value={t.txHash} label={`${STAGE_LABEL[t.stage].toLowerCase()} transaction hash`} />
              </>
            ) : null}
          </p>
        ) : t.chainSelector ? (
          <p className="timeline__ref muted">On {chainName(m, t.chainSelector)}</p>
        ) : null}
        {t.rule ? (
          <details className="rule">
            <summary>
              Rule <code className="code">{t.rule.id}</code>
            </summary>
            <p>{t.rule.description}</p>
            {t.rule.inputs.length ? (
              <KeyValueList items={t.rule.inputs.map((e) => ({ label: e.label, value: <EvidenceValue item={e} /> }))} />
            ) : null}
          </details>
        ) : null}
      </>
    ),
  }));
}

export function MessageDetailPage() {
  const { messageId = "" } = useParams();
  const message = useMessage(messageId);
  useDocumentTitle(`Message ${truncateMiddle(messageId)}`);
  if (message.isPending) return <Loading label="Loading message" />;
  if (message.isError) return <ErrorState error={message.error} onRetry={() => void message.refetch()} context="Message" />;
  const m = message.data;

  const eventColumns: Column<EventRef>[] = [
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
          {m.expectations ? (
            <div className="expectations">
              <h3 className="subhead">Expected deadlines</h3>
              <KeyValueList
                items={[
                  { label: "Source finality by", value: m.expectations.sourceFinalityBy ? <RelativeTime iso={m.expectations.sourceFinalityBy} focusable /> : "–" },
                  { label: "Commit by", value: m.expectations.commitBy ? <RelativeTime iso={m.expectations.commitBy} focusable /> : "–" },
                  { label: "Execution by", value: m.expectations.executionBy ? <RelativeTime iso={m.expectations.executionBy} focusable /> : "–" },
                  { label: "Rules", value: m.expectations.ruleIds.map((r) => <code key={r} className="code">{r} </code>) },
                ]}
              />
            </div>
          ) : null}
        </Panel>
        <Panel title="Message">
          <KeyValueList
            items={[
              { label: "Message id", value: <CopyableHash value={m.messageId} label="message id" full /> },
              { label: "Lane", value: <code className="code">{m.laneId}</code> },
              { label: "Sequence", value: <span className="num">{formatInt(m.sequenceNumber)}</span> },
              { label: "Sender", value: <CopyableHash value={m.sender} label="sender address" /> },
              { label: "Receiver", value: <CopyableHash value={m.receiver} label="receiver address" /> },
              { label: "Sent", value: <RelativeTime iso={m.sentAt} focusable /> },
              { label: "Source transaction", value: <CopyableHash value={m.sourceTxHash} label="source transaction hash" /> },
              {
                label: "Destination transaction",
                value: m.destTxHash ? <CopyableHash value={m.destTxHash} label="destination transaction hash" /> : <span className="muted">Not executed yet</span>,
              },
              {
                label: "End to end",
                value: m.endToEndSeconds !== undefined ? formatDuration(m.endToEndSeconds) : `${formatDuration(m.ageSeconds)} so far`,
              },
              {
                label: "Fee",
                value: (
                  <>
                    <span className="num">{m.feeAmount}</span> base units of <CopyableHash value={m.feeToken} label="fee token address" />
                  </>
                ),
              },
              { label: "Data", value: `${formatInt(m.dataLength)} bytes` },
              {
                label: "Token transfers",
                value: m.tokenTransfers.length ? (
                  <ul className="plain-list">
                    {m.tokenTransfers.map((t, i) => (
                      <li key={i}>
                        <span className="num">{t.amount}</span> of <CopyableHash value={t.token} label="token address" />
                      </li>
                    ))}
                  </ul>
                ) : (
                  "None"
                ),
              },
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
          rowKey={(e) => `${e.chainSelector}/${e.blockHash}/${e.logIndex}`}
          status="success"
          rowTone={(e) => (e.canonical ? undefined : "warn")}
          empty={<EmptyRows title="No events recorded" />}
        />
      </Panel>
    </>
  );
}
