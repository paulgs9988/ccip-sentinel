import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { parse } from "yaml";

interface OpenApiDoc {
  paths: Record<string, Record<string, { operationId?: string }>>;
  components: { schemas: Record<string, { enum?: string[]; properties?: Record<string, { enum?: string[] }> }> };
}

/** The API description, read from the repository (tests run from web/). */
export function openapi(): OpenApiDoc {
  return parse(readFileSync(resolve(process.cwd(), "../api/openapi.yaml"), "utf8")) as OpenApiDoc;
}

export interface SpecOperation {
  operationId: string;
  method: string;
  path: string;
}

export function specOperations(doc: OpenApiDoc = openapi()): SpecOperation[] {
  const out: SpecOperation[] = [];
  for (const [path, item] of Object.entries(doc.paths)) {
    for (const [method, op] of Object.entries(item)) {
      if (op && typeof op === "object" && op.operationId) out.push({ operationId: op.operationId, method, path });
    }
  }
  return out;
}
