import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { api, unwrap } from "./client";
import type { Lane, QueryParams } from "./types";

/**
 * Query keys. The first element names the resource; live-update hints invalidate
 * by that prefix (see stream.ts).
 */
export const queryKeys = {
  meta: () => ["meta"] as const,
  chains: () => ["chains", "list"] as const,
  chain: (selector: string) => ["chains", "detail", selector] as const,
  providers: (q: QueryParams<"listProviders">) => ["providers", "list", q] as const,
  sync: (q: QueryParams<"listSyncStreams">) => ["sync", "list", q] as const,
  reorgs: (q: QueryParams<"listReorgs">) => ["reorgs", "list", q] as const,
  reconciliations: (q: QueryParams<"listReconciliations">) => ["reconciliations", "list", q] as const,
  incidents: (q: QueryParams<"listIncidents">) => ["incidents", "list", q] as const,
  incident: (id: string) => ["incidents", "detail", id] as const,
  lanes: () => ["lanes", "list"] as const,
  alertRules: () => ["alerts", "rules"] as const,
  messages: (q: QueryParams<"listMessages">) => ["messages", "list", q] as const,
  message: (id: string) => ["messages", "detail", id] as const,
  statsOverview: () => ["stats", "overview"] as const,
  statsLatency: (q: QueryParams<"getStatsLatency">) => ["stats", "latency", q] as const,
};

export type ResourceKey =
  | "meta"
  | "chains"
  | "providers"
  | "sync"
  | "reorgs"
  | "reconciliations"
  | "incidents"
  | "lanes"
  | "alerts"
  | "messages"
  | "stats";

/** Drops empty filter values so query keys and URLs stay canonical. */
export function clean<T extends object>(q: T): T {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(q)) {
    if (v === undefined || v === null || v === "") continue;
    if (Array.isArray(v) && v.length === 0) continue;
    out[k] = v;
  }
  return out as T;
}

export function useMeta() {
  return useQuery({
    queryKey: queryKeys.meta(),
    queryFn: () => unwrap(api().GET("/api/v1/meta")),
    staleTime: 60_000,
  });
}

export function useChains() {
  return useQuery({
    queryKey: queryKeys.chains(),
    queryFn: () => unwrap(api().GET("/api/v1/chains")),
  });
}

export function useChain(selector: string) {
  return useQuery({
    queryKey: queryKeys.chain(selector),
    queryFn: () =>
      unwrap(api().GET("/api/v1/chains/{chainSelector}", { params: { path: { chainSelector: selector } } })),
  });
}

export function useProviders(q: QueryParams<"listProviders"> = {}) {
  const query = clean(q);
  return useQuery({
    queryKey: queryKeys.providers(query),
    queryFn: () => unwrap(api().GET("/api/v1/providers", { params: { query } })),
  });
}

export function useSyncStreams(q: QueryParams<"listSyncStreams"> = {}) {
  const query = clean(q);
  return useQuery({
    queryKey: queryKeys.sync(query),
    queryFn: () => unwrap(api().GET("/api/v1/sync", { params: { query } })),
  });
}

export function useReorgs(q: QueryParams<"listReorgs"> = {}) {
  const query = clean(q);
  return useQuery({
    queryKey: queryKeys.reorgs(query),
    queryFn: () => unwrap(api().GET("/api/v1/reorgs", { params: { query } })),
    placeholderData: keepPreviousData,
  });
}

export function useReconciliations(q: QueryParams<"listReconciliations"> = {}) {
  const query = clean(q);
  return useQuery({
    queryKey: queryKeys.reconciliations(query),
    queryFn: () => unwrap(api().GET("/api/v1/reconciliations", { params: { query } })),
    placeholderData: keepPreviousData,
  });
}

export function useIncidents(q: QueryParams<"listIncidents"> = {}) {
  const query = clean(q);
  return useQuery({
    queryKey: queryKeys.incidents(query),
    queryFn: () => unwrap(api().GET("/api/v1/incidents", { params: { query } })),
    placeholderData: keepPreviousData,
  });
}

export function useIncident(id: string) {
  return useQuery({
    queryKey: queryKeys.incident(id),
    queryFn: () => unwrap(api().GET("/api/v1/incidents/{incidentId}", { params: { path: { incidentId: id } } })),
  });
}

/**
 * Pages through every lane, following nextCursor until it is null (ARCHITECTURE.md 28.1). A repeated cursor or a
 * response beyond the defensive page bound is an error. An aborted signal stops paging between pages and cancels
 * the request in flight.
 */
export const MAX_LANE_PAGES = 250;

export async function fetchAllLanes(signal?: AbortSignal): Promise<{ items: Lane[] }> {
  const items: Lane[] = [];
  const seen = new Set<string>();
  let cursor: string | null = null;
  for (let page = 0; page < MAX_LANE_PAGES; page += 1) {
    signal?.throwIfAborted();
    const query: QueryParams<"listLanes"> = cursor === null ? { limit: 200 } : { limit: 200, cursor };
    const body = await unwrap(api().GET("/api/v1/lanes", { params: { query }, signal }));
    items.push(...body.items);
    cursor = body.nextCursor;
    if (cursor === null) return { items };
    if (seen.has(cursor)) throw new Error(`The list of lanes repeated the cursor ${cursor}, so it would never end.`);
    seen.add(cursor);
  }
  throw new Error(`The list of lanes exceeded the safety limit of ${MAX_LANE_PAGES} pages.`);
}

export function useLanes() {
  return useQuery({
    queryKey: queryKeys.lanes(),
    queryFn: ({ signal }) => fetchAllLanes(signal),
  });
}

export function useAlertRules() {
  return useQuery({
    queryKey: queryKeys.alertRules(),
    queryFn: () => unwrap(api().GET("/api/v1/alerts/rules")),
  });
}

export function useMessages(q: QueryParams<"listMessages"> = {}) {
  const query = clean(q);
  return useQuery({
    queryKey: queryKeys.messages(query),
    queryFn: () => unwrap(api().GET("/api/v1/messages", { params: { query } })),
    placeholderData: keepPreviousData,
  });
}

export function useMessage(id: string) {
  return useQuery({
    queryKey: queryKeys.message(id),
    queryFn: () => unwrap(api().GET("/api/v1/messages/{messageId}", { params: { path: { messageId: id } } })),
  });
}

export function useStatsOverview() {
  return useQuery({
    queryKey: queryKeys.statsOverview(),
    queryFn: () => unwrap(api().GET("/api/v1/stats/overview")),
  });
}

export function useStatsLatency(q: QueryParams<"getStatsLatency"> = {}) {
  const query = clean(q);
  return useQuery({
    queryKey: queryKeys.statsLatency(query),
    queryFn: () => unwrap(api().GET("/api/v1/stats/latency", { params: { query } })),
    placeholderData: keepPreviousData,
  });
}
