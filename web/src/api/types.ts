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
export type IncidentStatus = Schemas["IncidentStatus"];
export type IncidentResolution = Schemas["IncidentResolution"];
export type DestinationView = Schemas["DestinationView"];
export type LaneGates = Schemas["LaneGates"];
export type ChainStatus = Schemas["ChainStatus"];
export type Lane = Schemas["Lane"];
export type Ramp = Schemas["Ramp"];
export type LaneSideStatus = Schemas["LaneSideStatus"];
export type MessageVersion = Schemas["MessageVersion"];
export type MessageState = Schemas["MessageState"];
export type MessageFlag = Schemas["MessageFlag"];
export type AssessmentReason = Schemas["AssessmentReason"];
export type RuleId = Schemas["RuleId"];
export type RequestedFinalityMode = Schemas["RequestedFinalityMode"];
export type MessageSummary = Schemas["MessageSummary"];
export type MessageDetail = Schemas["MessageDetail"];
export type SourceReadiness = Schemas["SourceReadiness"];
export type TimelineEntry = Schemas["TimelineEntry"];
export type TimelineKind = Schemas["TimelineKind"];
export type TimelineStatus = Schemas["TimelineStatus"];
export type EventRow = Schemas["EventRow"];
export type EventName = Schemas["EventName"];
export type Expectations = Schemas["Expectations"];
export type Anomaly = Schemas["Anomaly"];
export type Overview = Schemas["Overview"];
export type LatencyStage = Schemas["LatencyStage"];
export type Latency = Schemas["Latency"];
export type LatencyStats = Schemas["LatencyStats"];
export type HistogramBucket = Schemas["HistogramBucket"];
export type AlertRule = Schemas["AlertRule"];
export type AlertRuleKind = Schemas["AlertRuleKind"];
export type AlertRuleList = Schemas["AlertRuleList"];
export type AlertChannel = Schemas["AlertChannel"];
export type AlertThreshold = Schemas["Threshold"];
export type ThresholdName = Schemas["ThresholdName"];
export type AlertNotification = Schemas["AlertNotification"];
export type StreamTopic = Schemas["StreamTopic"];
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
export type MessageSort = NonNullable<QueryParams<"listMessages">["sort"]>;

/**
 * Runtime lists of API enum values. Each is derived from a Record keyed by the
 * generated enum type, so the type checker fails when the API description adds or
 * removes a value. Key order is the display order.
 */
function values<T extends string>(record: Record<T, true>): T[] {
  return Object.keys(record) as T[];
}

export const DATA_SOURCES = values<DataSource>({ live: true, simulated: true });
export const DATA_MODES = values<DataMode>({ live: true, simulated: true, mixed: true });
export const MESSAGE_VERSIONS = values<MessageVersion>({ "2.0": true, "1.6": true });
export const MESSAGE_STATES = values<MessageState>({
  sent: true,
  source_finalized: true,
  committed: true,
  failed: true,
  executed: true,
  orphaned: true,
});
export const MESSAGE_FLAGS = values<MessageFlag>({
  delayed: true,
  stalled: true,
  manual_execution_eligible: true,
  reorged: true,
});
/** In the order core.AssessMessage tries them, with assessed last (ARCHITECTURE.md 25.1). */
export const ASSESSMENT_REASONS = values<AssessmentReason>({
  executed: true,
  orphaned: true,
  send_not_observed: true,
  not_ready: true,
  destination_not_indexed: true,
  destination_not_live: true,
  destination_incomplete: true,
  before_coverage: true,
  destination_catching_up: true,
  assessed: true,
});
export const INCIDENT_RESOLUTIONS = values<IncidentResolution>({ cleared: true, expired: true });
export const ANOMALIES = values<Anomaly>({ duplicate_send: true, selector_mismatch: true, version_mismatch: true, multiple_success: true });
export const CHAIN_STATUSES = values<ChainStatus>({ live: true, syncing: true, degraded: true, halted: true, unknown: true });
export const SEVERITIES = values<Severity>({ info: true, warning: true, critical: true });
export const INCIDENT_STATUSES = values<IncidentStatus>({ open: true, resolved: true });
export const INCIDENT_KINDS = values<IncidentKind>({
  all_providers_down: true,
  chain_halted: true,
  reorg_beyond_finality: true,
  reconciliation_mismatch: true,
  unsupported_contract: true,
  decode_failures: true,
  messages_delayed: true,
  executions_failed: true,
  commit_unexecuted: true,
  finality_stalled: true,
  head_stalled: true,
  lane_cursed: true,
  lane_disabled: true,
});
export const LATENCY_STAGES = values<LatencyStage>({
  end_to_end: true,
  source_finality: true,
  commit: true,
  execution_after_ready: true,
});
export const RECONCILIATION_OUTCOMES = values<ReconciliationOutcome>({ match: true, repaired: true, inconclusive: true });
export const MESSAGE_SORTS = values<MessageSort>({ sentAt_desc: true, sentAt_asc: true, updatedAt_desc: true });
export const STREAM_TOPICS = values<StreamTopic>({
  chain: true,
  provider: true,
  sync: true,
  reorg: true,
  incident: true,
  lane: true,
  messages: true,
});
