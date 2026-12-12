import { Link, useParams } from "react-router";
import { useChain, useProviders, useReorgs, useSyncStreams } from "../api/queries";
import { useDocumentTitle } from "../app/hooks";
import { Panel } from "../ui/Card";
import { EntityHeader } from "../ui/Entity";
import { formatDuration, formatInt, humanize } from "../ui/format";
import { CopyableHash } from "../ui/Hash";
import { KeyValueList } from "../ui/KeyValue";
import { RelativeTime } from "../ui/RelativeTime";
import { ErrorState, Loading } from "../ui/States";
import { StatusPill } from "../ui/StatusPill";
import { ProvidersTable } from "./ProvidersPage";
import { ReorgsTable } from "./ReorgsPage";
import { SyncTable } from "./SyncPage";
import { FinalityPolicyText } from "./shared";

export function ChainDetailPage() {
  const { chainSelector = "" } = useParams();
  const chain = useChain(chainSelector);
  const providers = useProviders({ chainSelector });
  const sync = useSyncStreams({ chainSelector });
  const reorgs = useReorgs({ chainSelector, limit: 10 });
  useDocumentTitle(chain.data?.displayName ?? "Chain");

  if (chain.isPending) return <Loading label="Loading chain" />;
  if (chain.isError) return <ErrorState error={chain.error} onRetry={() => void chain.refetch()} context="Chain" />;
  const c = chain.data;
  return (
    <>
      <EntityHeader
        kind="chain"
        dataSource={c.dataSource}
        title={c.displayName}
        eyebrow={<Link to="/chains">Chains</Link>}
        status={<StatusPill value={c.status} />}
      >
        {c.statusReason ? <p className="page-description">{c.statusReason}</p> : null}
      </EntityHeader>
      <div className="grid grid--2">
        <Panel title="Identity">
          <KeyValueList
            items={[
              { label: "Name", value: c.name },
              { label: "Chain id", value: <span className="num">{c.chainId}</span> },
              { label: "Selector", value: <CopyableHash value={c.selector} label="chain selector" full /> },
              { label: "Network", value: humanize(c.networkType) },
              { label: "Indexing", value: c.enabled ? "Enabled" : "Disabled" },
              { label: "Updated", value: <RelativeTime iso={c.updatedAt} focusable /> },
            ]}
          />
        </Panel>
        <Panel title="Blocks and finality">
          <KeyValueList
            items={[
              {
                label: "Head",
                value: c.head ? (
                  <>
                    <span className="num">{formatInt(c.head.number)}</span> <CopyableHash value={c.head.hash} label="head block hash" />{" "}
                    <RelativeTime iso={c.head.timestamp} focusable />
                  </>
                ) : (
                  "Not seen"
                ),
              },
              {
                label: "Safe",
                value: c.safe ? (
                  <>
                    <span className="num">{formatInt(c.safe.number)}</span> <CopyableHash value={c.safe.hash} label="safe block hash" />
                  </>
                ) : (
                  <span className="muted">{c.finality.safeTag ? "Not reported" : "Chain has no meaningful safe tag"}</span>
                ),
              },
              {
                label: "Finalized",
                value: c.finalized ? (
                  <>
                    <span className="num">{formatInt(c.finalized.number)}</span>{" "}
                    <CopyableHash value={c.finalized.hash} label="finalized block hash" /> <RelativeTime iso={c.finalized.timestamp} focusable />
                  </>
                ) : (
                  "Not reported"
                ),
              },
              {
                label: "Verified through",
                value: c.verifiedThrough !== undefined ? <span className="num">{formatInt(c.verifiedThrough)}</span> : "No reconciliation pass yet",
                hint: "Highest block re-read after finality and found to match what is stored.",
              },
              { label: "Finality policy", value: <FinalityPolicyText finality={c.finality} /> },
              {
                label: "Expected finality",
                value: formatDuration(c.finality.expectedFinalitySeconds),
                hint: "From the deployment's configuration; it sets the default of the finality-stall alert. No judgement about a message rests on it.",
              },
              {
                label: "Ingest",
                value: c.ingest ? (
                  <>
                    Next block <span className="num">{formatInt(c.ingest.nextBlock)}</span>, lag{" "}
                    <span className="num">{formatInt(c.ingest.lagBlocks)}</span> blocks
                  </>
                ) : (
                  <span className="muted">Not started: no live stream yet</span>
                ),
              },
              { label: "Last reorg", value: c.lastReorgAt ? <RelativeTime iso={c.lastReorgAt} focusable /> : "None recorded" },
            ]}
          />
        </Panel>
      </div>
      <Panel title="RPC providers" flush>
        <ProvidersTable query={providers} nameOf={() => c.displayName} hideChain />
      </Panel>
      <Panel title="Sync streams" flush>
        <SyncTable query={sync} nameOf={() => c.displayName} />
      </Panel>
      <Panel title="Recent reorgs" flush actions={<Link to={`/reorgs?chainSelector=${c.selector}`}>All reorgs on this chain</Link>}>
        <ReorgsTable query={reorgs} nameOf={() => c.displayName} />
      </Panel>
    </>
  );
}
