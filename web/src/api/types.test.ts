import { describe, expect, it } from "vitest";
import { openapi } from "../test/openapi";
import {
  ASSESSMENT_REASONS,
  CHAIN_STATUSES,
  DATA_MODES,
  DATA_SOURCES,
  INCIDENT_KINDS,
  INCIDENT_RESOLUTIONS,
  INCIDENT_STATUSES,
  ANOMALIES,
  LATENCY_STAGES,
  MESSAGE_FLAGS,
  MESSAGE_STATES,
  MESSAGE_VERSIONS,
  RECONCILIATION_OUTCOMES,
  SEVERITIES,
  STREAM_TOPICS,
} from "./types";

const schemas = openapi().components.schemas;
const enumOf = (name: string) => schemas[name]?.enum ?? [];
const propEnum = (schema: string, prop: string) => schemas[schema]?.properties?.[prop]?.enum ?? [];

describe("runtime enum lists", () => {
  it.each([
    ["DataSource", DATA_SOURCES, enumOf("DataSource")],
    ["DataMode", DATA_MODES, enumOf("DataMode")],
    ["MessageVersion", MESSAGE_VERSIONS, enumOf("MessageVersion")],
    ["MessageState", MESSAGE_STATES, enumOf("MessageState")],
    ["AssessmentReason", ASSESSMENT_REASONS, enumOf("AssessmentReason")],
    ["ChainStatus", CHAIN_STATUSES, enumOf("ChainStatus")],
    ["StreamTopic", STREAM_TOPICS, enumOf("StreamTopic")],
    ["MessageFlag", MESSAGE_FLAGS, enumOf("MessageFlag")],
    ["Severity", SEVERITIES, enumOf("Severity")],
    ["IncidentKind", INCIDENT_KINDS, enumOf("IncidentKind")],
    ["LatencyStage", LATENCY_STAGES, enumOf("LatencyStage")],
    ["IncidentStatus", INCIDENT_STATUSES, enumOf("IncidentStatus")],
    ["IncidentResolution", INCIDENT_RESOLUTIONS, enumOf("IncidentResolution")],
    ["Anomaly", ANOMALIES, enumOf("Anomaly")],
    ["ReconciliationRun.outcome", RECONCILIATION_OUTCOMES, propEnum("ReconciliationRun", "outcome")],
  ] as const)("%s matches the API description", (_name, runtime, spec) => {
    expect(spec.length).toBeGreaterThan(0);
    expect([...runtime].sort()).toEqual([...spec].sort());
  });

  it("lists the assessment reasons in the order core.AssessMessage tries them", () => {
    expect(ASSESSMENT_REASONS).toEqual(enumOf("AssessmentReason"));
  });

  it("includes every kind of the alert evaluator", () => {
    expect(INCIDENT_KINDS).toEqual(expect.arrayContaining(enumOf("AlertRuleKind")));
  });
});
