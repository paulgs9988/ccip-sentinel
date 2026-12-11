import { describe, expect, it } from "vitest";
import { openapi } from "../test/openapi";
import {
  DATA_MODES,
  DATA_SOURCES,
  INCIDENT_KINDS,
  INCIDENT_STATUSES,
  LATENCY_STAGES,
  MESSAGE_FLAGS,
  MESSAGE_STATES,
  RECONCILIATION_OUTCOMES,
  SEVERITIES,
} from "./types";

const schemas = openapi().components.schemas;
const enumOf = (name: string) => schemas[name]?.enum ?? [];
const propEnum = (schema: string, prop: string) => schemas[schema]?.properties?.[prop]?.enum ?? [];

describe("runtime enum lists", () => {
  it.each([
    ["DataSource", DATA_SOURCES, enumOf("DataSource")],
    ["DataMode", DATA_MODES, enumOf("DataMode")],
    ["MessageState", MESSAGE_STATES, enumOf("MessageState")],
    ["MessageFlag", MESSAGE_FLAGS, enumOf("MessageFlag")],
    ["Severity", SEVERITIES, enumOf("Severity")],
    ["IncidentKind", INCIDENT_KINDS, enumOf("IncidentKind")],
    ["LatencyStage", LATENCY_STAGES, enumOf("LatencyStage")],
    ["Incident.status", INCIDENT_STATUSES, propEnum("Incident", "status")],
    ["ReconciliationRun.outcome", RECONCILIATION_OUTCOMES, propEnum("ReconciliationRun", "outcome")],
  ] as const)("%s matches the API description", (_name, runtime, spec) => {
    expect(spec.length).toBeGreaterThan(0);
    expect([...runtime].sort()).toEqual([...spec].sort());
  });

  it("includes head_stalled", () => {
    expect(INCIDENT_KINDS).toContain("head_stalled");
  });
});
