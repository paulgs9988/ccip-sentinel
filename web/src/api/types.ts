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

export const DATA_SOURCES = ["live", "simulated"] as const satisfies readonly DataSource[];
export const MESSAGE_STATES = [
  "sent",
  "source_finalized",
  "committed",
  "executed",
  "failed",
] as const satisfies readonly MessageState[];
export const MESSAGE_FLAGS = [
  "delayed",
  "stalled",
  "manual_execution_eligible",
  "reorged",
] as const satisfies readonly MessageFlag[];
export const SEVERITIES = ["info", "warning", "critical"] as const satisfies readonly Severity[];
export const INCIDENT_KINDS = [
  "provider_outage",
  "all_providers_down",
  "chain_halted",
  "ingest_lag",
  "deep_reorg",
  "reorg_beyond_finality",
  "reconciliation_mismatch",
  "lane_stalled",
  "message_stalled",
  "message_failed",
  "message_delayed",
] as const satisfies readonly IncidentKind[];
export const LATENCY_STAGES = [
  "source_finality",
  "commit",
  "execution",
  "end_to_end",
] as const satisfies readonly LatencyStage[];
