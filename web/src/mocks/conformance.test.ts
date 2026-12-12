import { describe, expect, it } from "vitest";
import type { Lane, LatencyStats } from "../api/types";
import { config } from "../config";
import { openapi } from "../test/openapi";
import { testFixtures } from "./server";

/**
 * Checks that every example in api/openapi.yaml, and every JSON body the mock
 * API serves, conforms to the schema the description gives for it. The checker
 * covers the subset of OpenAPI 3.0 schemas the description uses: $ref, type,
 * nullable, enum, allOf, anyOf, required, properties, additionalProperties,
 * items, pattern, format, minimum, maximum, minItems, maxItems and minLength,
 * with the formats date-time, uri-reference, int32 and int64. A schema with
 * any other keyword or format fails the check rather than pass unchecked.
 */

/** Keywords the checker validates. */
const VALIDATED = new Set([
  "$ref",
  "type",
  "nullable",
  "enum",
  "allOf",
  "anyOf",
  "required",
  "properties",
  "additionalProperties",
  "items",
  "pattern",
  "format",
  "minimum",
  "maximum",
  "minItems",
  "maxItems",
  "minLength",
]);
/** Keywords that only annotate and constrain nothing. */
const ANNOTATIONS = new Set(["description", "example", "default", "title"]);
const FORMATS = new Set(["date-time", "uri-reference", "int32", "int64"]);

/** Throws on a keyword or format the checker does not implement, so that nothing passes unchecked. */
function assertKnown(schema: Schema, at: string): void {
  for (const k of Object.keys(schema)) {
    if (!VALIDATED.has(k) && !ANNOTATIONS.has(k)) throw new Error(`${at}: the checker does not implement the keyword ${k}`);
  }
  if (schema.format !== undefined && !FORMATS.has(schema.format)) throw new Error(`${at}: the checker does not implement the format ${schema.format}`);
}

/** RFC 3986 URI reference: allowed characters only, well-formed percent escapes, and a reference a URL parser accepts. */
export function isUriReference(v: string): boolean {
  if (!/^[A-Za-z0-9\-._~:/?#[\]@!$&'()*+,;=%]*$/.test(v)) return false;
  if (/%(?![0-9A-Fa-f]{2})/.test(v)) return false;
  const scheme = /^([A-Za-z][A-Za-z0-9+.-]*):/.exec(v);
  if (!scheme && /^[^/?#]*:/.test(v)) return false;
  try {
    new URL(v, "http://reference.invalid/");
    return true;
  } catch {
    return false;
  }
}

interface Schema {
  $ref?: string;
  type?: "object" | "array" | "string" | "integer" | "number" | "boolean";
  nullable?: boolean;
  enum?: unknown[];
  allOf?: Schema[];
  anyOf?: Schema[];
  required?: string[];
  properties?: Record<string, Schema>;
  additionalProperties?: boolean | Schema;
  items?: Schema;
  pattern?: string;
  format?: string;
  minimum?: number;
  maximum?: number;
  minItems?: number;
  maxItems?: number;
  minLength?: number;
}

interface Media {
  schema?: Schema;
  example?: unknown;
  examples?: Record<string, { value: unknown }>;
}
interface Response {
  $ref?: string;
  content?: Record<string, Media>;
}
interface Operation {
  operationId: string;
  responses: Record<string, Response>;
}
interface Doc {
  paths: Record<string, Record<string, Operation>>;
  components: { schemas: Record<string, Schema>; responses: Record<string, Response> };
}

const doc = openapi() as unknown as Doc;
const UTC = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$/;

function resolveRef<T>(ref: string): T {
  const parts = ref.replace(/^#\//, "").split("/");
  let node: unknown = doc;
  for (const p of parts) node = (node as Record<string, unknown>)[p];
  if (node === undefined) throw new Error(`unresolved ${ref}`);
  return node as T;
}

function validate(schema: Schema, value: unknown, at = "$"): string[] {
  assertKnown(schema, at);
  if (schema.$ref) return validate(resolveRef<Schema>(schema.$ref), value, at);
  const errors: string[] = [];
  if (schema.allOf) for (const s of schema.allOf) errors.push(...validate(s, value, at));
  if (schema.anyOf && !schema.anyOf.some((s) => validate(s, value, at).length === 0)) errors.push(`${at}: matches no alternative`);
  if (value === null) {
    if (schema.type && !schema.nullable) errors.push(`${at}: null is not allowed`);
    if (schema.enum && !schema.enum.includes(null)) errors.push(`${at}: null is not in the enum`);
    return errors;
  }
  if (schema.enum && !schema.enum.includes(value)) errors.push(`${at}: ${JSON.stringify(value)} is not one of ${JSON.stringify(schema.enum)}`);
  switch (schema.type) {
    case "object": {
      if (typeof value !== "object" || Array.isArray(value)) return [...errors, `${at}: expected an object`];
      const obj = value as Record<string, unknown>;
      for (const r of schema.required ?? []) if (!(r in obj)) errors.push(`${at}: missing ${r}`);
      for (const [k, v] of Object.entries(obj)) {
        const prop = schema.properties?.[k];
        if (prop) errors.push(...validate(prop, v, `${at}.${k}`));
        else if (schema.additionalProperties === false) errors.push(`${at}: unexpected property ${k}`);
        else if (typeof schema.additionalProperties === "object") errors.push(...validate(schema.additionalProperties, v, `${at}.${k}`));
      }
      break;
    }
    case "array":
      if (!Array.isArray(value)) return [...errors, `${at}: expected an array`];
      if (schema.minItems !== undefined && value.length < schema.minItems) errors.push(`${at}: fewer than ${schema.minItems} items`);
      if (schema.maxItems !== undefined && value.length > schema.maxItems) errors.push(`${at}: more than ${schema.maxItems} items`);
      if (schema.items) value.forEach((v, i) => errors.push(...validate(schema.items!, v, `${at}[${i}]`)));
      break;
    case "string":
      if (typeof value !== "string") return [...errors, `${at}: expected a string`];
      if (schema.pattern && !new RegExp(schema.pattern).test(value)) errors.push(`${at}: ${value} does not match ${schema.pattern}`);
      if (schema.minLength !== undefined && value.length < schema.minLength) errors.push(`${at}: shorter than ${schema.minLength}`);
      if (schema.format === "date-time" && (!UTC.test(value) || Number.isNaN(Date.parse(value)))) errors.push(`${at}: ${value} is not an RFC 3339 time in UTC`);
      if (schema.format === "uri-reference" && !isUriReference(value)) errors.push(`${at}: ${value} is not a URI reference`);
      break;
    case "integer":
    case "number":
      if (typeof value !== "number" || (schema.type === "integer" && !Number.isInteger(value))) return [...errors, `${at}: expected ${schema.type}`];
      if (schema.format === "int32" && (value < -(2 ** 31) || value > 2 ** 31 - 1)) errors.push(`${at}: outside int32`);
      if (schema.format === "int64" && !Number.isSafeInteger(value)) errors.push(`${at}: not an integer a client can hold exactly`);
      if (schema.minimum !== undefined && value < schema.minimum) errors.push(`${at}: below ${schema.minimum}`);
      if (schema.maximum !== undefined && value > schema.maximum) errors.push(`${at}: above ${schema.maximum}`);
      break;
    case "boolean":
      if (typeof value !== "boolean") errors.push(`${at}: expected a boolean`);
      break;
    default:
  }
  return errors;
}

function jsonResponses(): { where: string; path: string; operationId: string; status: string; media: Media }[] {
  const out = [];
  for (const [path, item] of Object.entries(doc.paths)) {
    for (const [method, op] of Object.entries(item)) {
      for (const [status, r0] of Object.entries(op.responses)) {
        const r = r0.$ref ? resolveRef<Response>(r0.$ref) : r0;
        for (const [ct, media] of Object.entries(r.content ?? {})) {
          if (ct.includes("json")) out.push({ where: `${method.toUpperCase()} ${path} ${status} ${ct}`, path, operationId: op.operationId, status, media });
        }
      }
    }
  }
  return out;
}

/** Every schema in the description: components, parameters, responses and the stream's event data. */
function everySchema(): { at: string; schema: Schema }[] {
  const out: { at: string; schema: Schema }[] = [];
  const visit = (schema: Schema, at: string) => {
    out.push({ at, schema });
    for (const [k, v] of Object.entries(schema.properties ?? {})) visit(v, `${at}.properties.${k}`);
    if (schema.items) visit(schema.items, `${at}.items`);
    if (typeof schema.additionalProperties === "object") visit(schema.additionalProperties, `${at}.additionalProperties`);
    (schema.allOf ?? []).forEach((s, i) => visit(s, `${at}.allOf[${i}]`));
    (schema.anyOf ?? []).forEach((s, i) => visit(s, `${at}.anyOf[${i}]`));
  };
  const walk = (node: unknown, at: string) => {
    if (Array.isArray(node)) return node.forEach((n, i) => walk(n, `${at}[${i}]`));
    if (!node || typeof node !== "object") return;
    for (const [k, v] of Object.entries(node as Record<string, unknown>)) {
      if (k === "schema") visit(v as Schema, `${at}.schema`);
      else if (k === "schemas" || k === "x-sse-events") for (const [n, s] of Object.entries(v as Record<string, Schema>)) visit(s, `${at}.${k}.${n}`);
      else if (k !== "example" && k !== "examples") walk(v, `${at}.${k}`);
    }
  };
  walk(doc, "#");
  return out;
}

describe("the conformance checker", () => {
  it("implements every keyword and format the description uses", () => {
    const unknown: string[] = [];
    for (const { at, schema } of everySchema()) {
      try {
        assertKnown(schema, at);
      } catch (err) {
        unknown.push((err as Error).message);
      }
    }
    expect(unknown).toEqual([]);
  });

  it("refuses a keyword or a format it does not implement", () => {
    expect(() => validate({ type: "string", maxLength: 3 } as Schema, "abcd")).toThrow(/keyword maxLength/);
    expect(() => validate({ type: "string", oneOf: [] } as Schema, "x")).toThrow(/keyword oneOf/);
    expect(() => validate({ type: "string", format: "email" }, "x")).toThrow(/format email/);
  });

  it.each([
    ["about:blank", true],
    ["/api/v1/messages/0xab", true],
    ["https://example.org/problems/bad-request?x=1#y", true],
    ["../relative/path", true],
    ["%41", true],
    ["has space", false],
    ["bad%zz", false],
    ["a<b", false],
    ["1abc:def", false],
  ])("validates uri-reference: %s is %s", (value, ok) => {
    expect(validate({ type: "string", format: "uri-reference" }, value)).toHaveLength(ok ? 0 : 1);
  });
});

describe("api/openapi.yaml examples", () => {
  const cases = jsonResponses().flatMap(({ where, media }) => [
    ...(media.example !== undefined ? [{ where, schema: media.schema!, value: media.example }] : []),
    ...Object.entries(media.examples ?? {}).map(([name, ex]) => ({ where: `${where} [${name}]`, schema: media.schema!, value: ex.value })),
  ]);
  const schemaExamples = Object.entries(doc.components.schemas).flatMap(([name, s]) =>
    (s as { example?: unknown }).example !== undefined && s.type === "object"
      ? [{ where: `schema ${name}`, schema: { $ref: `#/components/schemas/${name}` }, value: (s as { example: unknown }).example }]
      : [],
  );

  it("has an example for every successful JSON response", () => {
    const missing = jsonResponses()
      .filter((r) => r.status === "200" && r.media.example === undefined && !r.media.examples)
      .map((r) => r.where);
    expect(missing).toEqual([]);
  });

  it.each([...cases, ...schemaExamples])("$where conforms to its schema", ({ schema, value }) => {
    expect(validate(schema, value)).toEqual([]);
  });

  it("never gives an exact delayed count for a lane whose destination is not indexed (ARCHITECTURE.md 28.4)", () => {
    const lanes: { where: string; id: unknown; lowerBound: unknown }[] = [];
    const visit = (v: unknown, where: string) => {
      if (Array.isArray(v)) v.forEach((x) => visit(x, where));
      else if (v && typeof v === "object") {
        const o = v as { id?: unknown; dest?: { indexed?: unknown }; counts?: { delayed?: { lowerBound?: unknown } } };
        if (o.dest && o.counts?.delayed) lanes.push({ where, id: o.id, lowerBound: o.dest.indexed === false ? o.counts.delayed.lowerBound : true });
        Object.values(o).forEach((x) => visit(x, where));
      }
    };
    for (const c of [...cases, ...schemaExamples]) visit(c.value, c.where);
    expect(lanes.length).toBeGreaterThan(0);
    expect(lanes.filter((l) => l.lowerBound !== true)).toEqual([]);
  });

  it("rejects a value that breaks the schema", () => {
    const m = doc.paths["/api/v1/messages"]!.get!.responses["200"]!.content!["application/json"]!;
    const broken = structuredClone(m.example) as { items: Record<string, unknown>[] };
    broken.items[0]!.state = "lost";
    delete broken.items[0]!.flags;
    broken.items[0]!.extra = 1;
    expect(validate(m.schema!, broken)).toHaveLength(3);
  });
});

describe("mock API responses", () => {
  const fx = testFixtures();
  const lane = fx.lanes.find((l) => l.source.indexed && l.dest.indexed)!;
  const twoDotZero = fx.messages.find((m) => m.summary.version === "2.0" && m.summary.state === "executed")!;
  const oneDotSix = fx.messages.find((m) => m.summary.version === "1.6" && m.summary.commit !== null)!;
  const urls: Record<string, string[]> = {
    "/api/v1/chains/{chainSelector}": [`/api/v1/chains/${fx.chains[0]!.selector}`],
    "/api/v1/incidents/{incidentId}": fx.incidents.slice(0, 5).map((i) => `/api/v1/incidents/${i.id}`),
    "/api/v1/messages/{messageId}": fx.messages.map((m) => `/api/v1/messages/${m.summary.messageId}`),
    "/api/v1/messages": ["/api/v1/messages?limit=200", "/api/v1/messages?state=orphaned&limit=200", "/api/v1/messages?sort=updatedAt_desc", "/api/v1/messages?flag=delayed&sort=sentAt_asc"],
    "/api/v1/stats/latency": [
      "/api/v1/stats/latency",
      "/api/v1/stats/latency?stage=source_finality&windowSeconds=2592000",
      "/api/v1/stats/latency?stage=commit",
      `/api/v1/stats/latency?stage=execution_after_ready&sourceSelector=${lane.source.selector}&destSelector=${lane.dest.selector}`,
    ],
    "/api/v1/lanes": ["/api/v1/lanes", "/api/v1/lanes?windowSeconds=3600"],
    "/api/v1/reorgs": ["/api/v1/reorgs?limit=200"],
    "/api/v1/reconciliations": ["/api/v1/reconciliations?limit=200"],
    "/api/v1/incidents": ["/api/v1/incidents?limit=200"],
  };
  const cases = jsonResponses()
    .filter((r) => r.status === "200")
    .flatMap((r) => (urls[r.path] ?? [r.path]).map((url) => ({ url, schema: r.media.schema! })));

  it.each(cases)("$url conforms to the API description", async ({ url, schema }) => {
    const res = await fetch(`${config.apiBaseUrl}${url}`);
    expect(res.status).toBe(200);
    if (url.startsWith("/api/v1/")) expect(res.headers.get("Cache-Control")).toBe("no-store");
    expect(validate(schema, await res.json())).toEqual([]);
  });

  it("serves 2.0 and 1.6 messages with the timeline of ARCHITECTURE.md 23.4", () => {
    expect(twoDotZero.detail.timeline.map((t) => t.kind)).toEqual(["send", "source_finality", "verification", "execution"]);
    expect(twoDotZero.detail.timeline[2]).toMatchObject({ status: "not_observable", provenance: null });
    expect(oneDotSix.detail.timeline.map((t) => t.kind)).toContain("commit");
    expect(oneDotSix.detail.timeline.map((t) => t.kind)).not.toContain("verification");
  });

  it("covers every assessment reason, witnessed and unwitnessed readiness, and lower bounds", () => {
    const reasons = new Set(fx.messages.map((m) => m.summary.assessment.reason));
    expect([...reasons].sort()).toEqual([...(doc.components.schemas.AssessmentReason!.enum as string[])].sort());
    const ready = fx.messages.filter((m) => m.summary.sourceReady?.ready);
    expect(ready.some((m) => m.summary.sourceReady!.witnessed)).toBe(true);
    expect(ready.some((m) => !m.summary.sourceReady!.witnessed)).toBe(true);
    for (const m of ready) {
      const l = m.detail.latency;
      if (!m.summary.sourceReady!.witnessed) expect(l.sourceFinality).toBeNull();
      if (l.executionAfterReady) expect(l.executionAfterReady.lowerBound).toBe(!m.summary.sourceReady!.witnessed);
    }
    for (const m of fx.messages) {
      const e = m.detail.expectations;
      expect(e.base !== null).toBe(e.reason === "assessed");
      expect(e.baseWitnessed !== null).toBe(e.reason === "assessed");
    }
  });

  it("serves lanes with ramp sides as rule lane-status/v1 reads them", async () => {
    const body = (await (await fetch(`${config.apiBaseUrl}/api/v1/lanes`)).json()) as { items: Lane[] };
    const ramps = body.items.flatMap((l) => [...l.onRamps, ...l.offRamps]);
    expect(ramps.some((r) => r.status?.enabled === "disabled")).toBe(true);
    expect(ramps.some((r) => r.status?.cursed === "unknown" && r.status.unknownReason)).toBe(true);
    expect(ramps.some((r) => !r.supported && r.unsupportedReason === "older_version" && !r.active)).toBe(true);
    expect(ramps.some((r) => !r.confirmed && r.status === null)).toBe(true);
    expect(body.items.some((l) => l.counts.delayed.lowerBound)).toBe(true);
  });

  it("leaves unwitnessed readiness out of the stages that depend on it, and uses nearest rank", async () => {
    for (const stage of ["source_finality", "execution_after_ready"]) {
      const s = (await (await fetch(`${config.apiBaseUrl}/api/v1/stats/latency?stage=${stage}&windowSeconds=2592000`)).json()) as LatencyStats;
      expect(s.unwitnessedExcluded).toBeGreaterThan(0);
      expect(s.count).toBeGreaterThan(0);
      expect(Number.isInteger(s.percentiles.p50)).toBe(true);
    }
    const e2e = (await (await fetch(`${config.apiBaseUrl}/api/v1/stats/latency?windowSeconds=2592000`)).json()) as LatencyStats;
    expect(e2e.unwitnessedExcluded).toBe(0);
    const samples = fx.messages
      .flatMap((m) => (m.times.sentAt !== null && m.times.executedAt !== null ? [Math.floor((m.times.executedAt - m.times.sentAt) / 1000)] : []))
      .sort((a, b) => a - b);
    expect(e2e.count).toBe(samples.length);
    expect(e2e.percentiles.p50).toBe(samples[Math.ceil(0.5 * samples.length) - 1]);
    expect(e2e.percentiles.p99).toBe(samples[Math.ceil(0.99 * samples.length) - 1]);
  });

  it("answers errors as problem details", async () => {
    for (const url of ["/api/v1/messages?unknown=1", "/api/v1/messages?q=hello", "/api/v1/stats/latency?windowSeconds=2592001", `/api/v1/messages/0x${"0".repeat(64)}`]) {
      const res = await fetch(`${config.apiBaseUrl}${url}`);
      expect(res.headers.get("Content-Type")).toContain("application/problem+json");
      expect(validate({ $ref: "#/components/schemas/Problem" }, await res.json())).toEqual([]);
    }
  });
});
