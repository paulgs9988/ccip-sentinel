import type { components, operations, paths } from "./schema";

export type { components, operations, paths };

type Schemas = components["schemas"];

export type DataSource = Schemas["DataSource"];
export type DataMode = Schemas["DataMode"];
export type Provenance = Schemas["Provenance"];
export type Severity = Schemas["Severity"];
export type Problem = Schemas["Problem"];
export type Meta = Schemas["Meta"];
export type Chain = Schemas["Chain"];
export type ChainRef = Schemas["ChainRef"];
export type BlockRef = Schemas["BlockRef"];
export type BlockPointer = Schemas["BlockPointer"];
export type FinalityPolicy = Schemas["FinalityPolicy"];
export type Provider = Schemas["Provider"];
export type SyncStream = Schemas["SyncStream"];
export type Reorg = Schemas["Reorg"];
export type ReconciliationRun = Schemas["ReconciliationRun"];
export type Incident = Schemas["Incident"];
export type IncidentKind = Schemas["IncidentKind"];
export type Evidence = Schemas["Evidence"];
export type Lane = Schemas["Lane"];
export type MessageState = Schemas["MessageState"];
export type MessageFlag = Schemas["MessageFlag"];
export type MessageSummary = Schemas["MessageSummary"];
export type MessageDetail = Schemas["MessageDetail"];
export type TimelineEntry = Schemas["TimelineEntry"];
export type EventRef = Schemas["EventRef"];
export type Overview = Schemas["Overview"];
export type LatencyStage = Schemas["LatencyStage"];
export type LatencyStats = Schemas["LatencyStats"];
export type HistogramBucket = Schemas["HistogramBucket"];
export type AlertRule = Schemas["AlertRule"];
export type Readiness = Schemas["Readiness"];
export type Liveness = Schemas["Liveness"];

export type OperationId = keyof operations;

/** JSON or text body of an operation's success response. */
export type SuccessBody<K extends OperationId> = operations[K]["responses"] extends { 200: { content: infer C } }
  ? C extends { "application/json": infer J }
    ? J
    : C extends { [type: string]: infer T }
      ? T
      : never
  : never;

export type QueryParams<K extends OperationId> = operations[K]["parameters"] extends { query?: infer Q }
  ? NonNullable<Q>
  : never;

export type ReconciliationOutcome = ReconciliationRun["outcome"];
export type IncidentStatus = Incident["status"];
export type TimelineStatus = TimelineEntry["status"];
export type MessageSort = NonNullable<QueryParams<"listMessages">["sort"]>;
export type StreamTopic = NonNullable<QueryParams<"streamEvents">["topics"]>[number];

/**
 * Runtime lists of API enum values. Each is derived from a Record keyed by the
 * generated enum type, so the type checker fails when the API description adds or
 * removes a value. Key order is the display order.
 */
function values<T extends string>(record: Record<T, true>): T[] {
  return Object.keys(record) as T[];
}

export const DATA_SOURCES = values<DataSource>({ live: true, simulated: true });
export const DATA_MODES = values<DataMode>({ live: true, simulated: true, mixed: true, empty: true });
export const MESSAGE_STATES = values<MessageState>({
  sent: true,
  source_finalized: true,
  committed: true,
  executed: true,
  failed: true,
});
export const MESSAGE_FLAGS = values<MessageFlag>({
  delayed: true,
  stalled: true,
  manual_execution_eligible: true,
  reorged: true,
});
export const SEVERITIES = values<Severity>({ info: true, warning: true, critical: true });
export const INCIDENT_STATUSES = values<IncidentStatus>({ open: true, resolved: true });
export const INCIDENT_KINDS = values<IncidentKind>({
  provider_outage: true,
  all_providers_down: true,
  chain_halted: true,
  head_stalled: true,
  ingest_lag: true,
  deep_reorg: true,
  reorg_beyond_finality: true,
  reconciliation_mismatch: true,
  lane_stalled: true,
  message_stalled: true,
  message_failed: true,
  message_delayed: true,
});
export const LATENCY_STAGES = values<LatencyStage>({
  source_finality: true,
  commit: true,
  execution: true,
  end_to_end: true,
});
export const RECONCILIATION_OUTCOMES = values<ReconciliationOutcome>({ match: true, repaired: true, inconclusive: true });
export const MESSAGE_SORTS = values<MessageSort>({ sentAt_desc: true, sentAt_asc: true, updatedAt_desc: true });
export const STREAM_TOPICS = values<StreamTopic>({
  chains: true,
  providers: true,
  sync: true,
  reorgs: true,
  incidents: true,
  messages: true,
});
