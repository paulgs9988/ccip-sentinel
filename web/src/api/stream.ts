import type { QueryClient, QueryKey } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import type { components } from "./schema";
import type { StreamTopic } from "./types";

type Schemas = components["schemas"];

/** Event names and payloads from the x-sse-events extension of GET /api/v1/stream. */
export interface StreamHints {
  resync: Schemas["ResyncEvent"];
  "chain.updated": Schemas["ChainUpdatedEvent"];
  "provider.updated": Schemas["ProviderUpdatedEvent"];
  "sync.updated": Schemas["SyncUpdatedEvent"];
  "reorg.detected": Schemas["ReorgDetectedEvent"];
  "incident.updated": Schemas["IncidentUpdatedEvent"];
  "lane.updated": Schemas["LaneUpdatedEvent"];
  "message.updated": Schemas["MessageUpdatedEvent"];
  "messages.changed": Schemas["MessagesChangedEvent"];
}
export type HintName = keyof StreamHints;

/** The stream topic (subscription) each event belongs to; resync is sent whatever the topics. */
export const HINT_TOPIC: { [K in HintName]: StreamTopic | null } = {
  resync: null,
  "chain.updated": "chain",
  "provider.updated": "provider",
  "sync.updated": "sync",
  "reorg.detected": "reorg",
  "incident.updated": "incident",
  "lane.updated": "lane",
  "message.updated": "messages",
  "messages.changed": "messages",
};

/**
 * Which cached queries each hint makes stale. Hints carry no data: the
 * dashboard always refetches through the REST endpoints. An empty list means
 * every query: resync says that hints may have been lost.
 */
export const HINT_INVALIDATIONS: { [K in HintName]: (payload: StreamHints[K]) => QueryKey[] } = {
  resync: () => [[]],
  "chain.updated": (p) => [["chains", "list"], ["chains", "detail", p.chainSelector], ["stats"], ["meta"], ["lanes"]],
  "provider.updated": () => [["providers"], ["chains"]],
  "sync.updated": () => [["sync"], ["chains"]],
  "reorg.detected": (p) => [["reorgs"], ["reconciliations"], ["chains", "list"], ["chains", "detail", p.chainSelector]],
  "incident.updated": (p) => [["incidents", "list"], ["incidents", "detail", p.incidentId], ["stats"]],
  "lane.updated": () => [["lanes"]],
  "message.updated": (p) => [["messages", "list"], ["messages", "detail", p.messageId], ["stats"], ["lanes"]],
  "messages.changed": () => [["messages"], ["stats"], ["lanes"]],
};

export const HINT_NAMES = Object.keys(HINT_INVALIDATIONS) as HintName[];

/**
 * connecting: first attempt in progress. open: receiving hints.
 * reconnecting: the stream dropped and a retry is scheduled.
 * polling: the stream is unavailable; data is refreshed on an interval while retries continue.
 */
export type StreamState = "connecting" | "open" | "reconnecting" | "polling";

/** The subset of EventSource used here, so tests can supply a fake. */
export interface EventSourceLike {
  onopen: ((ev: Event) => unknown) | null;
  onerror: ((ev: Event) => unknown) | null;
  addEventListener(type: string, listener: (ev: MessageEvent<string>) => void): void;
  close(): void;
}
export type EventSourceFactory = (url: string) => EventSourceLike;

export interface LiveUpdatesOptions {
  url: string;
  queryClient: QueryClient;
  /** null means the environment has no EventSource: poll from the start. */
  createEventSource: EventSourceFactory | null;
  /** Random source in [0, 1) for jitter; injectable for deterministic tests. */
  random?: () => number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  pollIntervalMs?: number;
  /** Consecutive failed connections before falling back to polling. */
  failuresBeforePolling?: number;
  /**
   * While the stream is open: how often the queries that show flags, or counts that depend on them, are read again.
   * Flags change as time passes and no hint announces it (ARCHITECTURE.md 28.2).
   */
  flagRefreshMs?: number;
  onStateChange?: (state: StreamState) => void;
}

/** Capped exponential backoff with equal jitter: between half and all of the capped delay. */
export function backoffDelay(attempt: number, baseMs: number, maxMs: number, random: () => number): number {
  const capped = Math.min(maxMs, baseMs * 2 ** Math.max(0, attempt - 1));
  return Math.round(capped / 2 + random() * (capped / 2));
}

export function defaultEventSourceFactory(): EventSourceFactory | null {
  if (typeof globalThis.EventSource !== "function") return null;
  return (url) => new globalThis.EventSource(url) as unknown as EventSourceLike;
}

/**
 * Queries whose answer depends on flags computed when the request is served: message lists and details, the overview
 * totals and the lane figures. No hint announces that a message became late, so these are read again on a timer.
 */
export const FLAG_DEPENDENT_KEYS: readonly QueryKey[] = [["messages"], ["stats", "overview"], ["lanes"]];

export class LiveUpdates {
  private readonly opts: Required<Omit<LiveUpdatesOptions, "onStateChange" | "createEventSource">> &
    Pick<LiveUpdatesOptions, "onStateChange" | "createEventSource">;
  private source: EventSourceLike | null = null;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private pollTimer: ReturnType<typeof setInterval> | null = null;
  private flagTimer: ReturnType<typeof setInterval> | null = null;
  private failures = 0;
  private hadFailure = false;
  private stopped = true;
  private current: StreamState = "connecting";

  constructor(options: LiveUpdatesOptions) {
    this.opts = {
      random: Math.random,
      baseDelayMs: 1_000,
      maxDelayMs: 30_000,
      pollIntervalMs: 15_000,
      failuresBeforePolling: 3,
      flagRefreshMs: 30_000,
      ...options,
    };
  }

  get state(): StreamState {
    return this.current;
  }

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.failures = 0;
    if (!this.opts.createEventSource) {
      this.startPolling();
      return;
    }
    this.setState("connecting");
    this.connect();
  }

  stop(): void {
    this.stopped = true;
    this.closeSource();
    if (this.retryTimer) clearTimeout(this.retryTimer);
    this.retryTimer = null;
    this.stopPolling();
    this.stopFlagRefresh();
  }

  private setState(next: StreamState): void {
    if (next === this.current) return;
    this.current = next;
    this.opts.onStateChange?.(next);
  }

  private connect(): void {
    const factory = this.opts.createEventSource;
    if (this.stopped || !factory) return;
    let source: EventSourceLike;
    try {
      source = factory(this.opts.url);
    } catch {
      this.handleFailure();
      return;
    }
    this.source = source;
    source.onopen = () => {
      if (this.source !== source) return;
      const wasPolling = this.pollTimer !== null;
      this.failures = 0;
      this.stopPolling();
      this.setState("open");
      this.startFlagRefresh();
      // Hints may have been missed while disconnected: refresh what is on screen.
      if (wasPolling || this.hadFailure) void this.opts.queryClient.invalidateQueries();
      this.hadFailure = false;
    };
    source.onerror = () => {
      if (this.source !== source) return;
      this.closeSource();
      this.handleFailure();
    };
    for (const name of HINT_NAMES) {
      source.addEventListener(name, (ev) => {
        if (this.source !== source) return;
        this.applyHint(name, ev.data);
      });
    }
  }

  private handleFailure(): void {
    if (this.stopped) return;
    this.failures += 1;
    this.hadFailure = true;
    if (this.failures >= this.opts.failuresBeforePolling) {
      this.startPolling();
    } else {
      this.setState("reconnecting");
    }
    const delay = backoffDelay(this.failures, this.opts.baseDelayMs, this.opts.maxDelayMs, this.opts.random);
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null;
      this.connect();
    }, delay);
  }

  private applyHint(name: HintName, raw: string): void {
    let payload: unknown;
    try {
      payload = JSON.parse(raw);
    } catch {
      return;
    }
    if (typeof payload !== "object" || payload === null) return;
    const keys = (HINT_INVALIDATIONS[name] as (p: unknown) => QueryKey[])(payload);
    for (const queryKey of keys) {
      void this.opts.queryClient.invalidateQueries({ queryKey });
    }
  }

  private startPolling(): void {
    this.setState("polling");
    if (this.pollTimer) return;
    this.pollTimer = setInterval(() => {
      void this.opts.queryClient.invalidateQueries();
    }, this.opts.pollIntervalMs);
  }

  private startFlagRefresh(): void {
    if (this.flagTimer) return;
    this.flagTimer = setInterval(() => {
      for (const queryKey of FLAG_DEPENDENT_KEYS) void this.opts.queryClient.invalidateQueries({ queryKey });
    }, this.opts.flagRefreshMs);
  }

  private stopFlagRefresh(): void {
    if (this.flagTimer) clearInterval(this.flagTimer);
    this.flagTimer = null;
  }

  private stopPolling(): void {
    if (this.pollTimer) clearInterval(this.pollTimer);
    this.pollTimer = null;
  }

  private closeSource(): void {
    this.stopFlagRefresh();
    if (this.source) {
      this.source.onopen = null;
      this.source.onerror = null;
      this.source.close();
    }
    this.source = null;
  }
}

/**
 * Subscribes to change hints for as long as the calling component is mounted and
 * returns the connection state. Pass `enabled: false` to switch it off.
 * `createEventSource` must be stable across renders; `random` may change freely.
 */
export function useLiveUpdates(options: LiveUpdatesOptions & { enabled?: boolean }): StreamState {
  const { enabled = true, url, queryClient, createEventSource, random, baseDelayMs, maxDelayMs, pollIntervalMs, failuresBeforePolling } =
    options;
  const [state, setState] = useState<StreamState>(createEventSource ? "connecting" : "polling");
  const randomRef = useRef(random);
  useEffect(() => {
    randomRef.current = random;
  }, [random]);
  useEffect(() => {
    if (!enabled) return;
    const live = new LiveUpdates({
      url,
      queryClient,
      createEventSource,
      onStateChange: setState,
      random: () => (randomRef.current ?? Math.random)(),
      ...(baseDelayMs !== undefined ? { baseDelayMs } : {}),
      ...(maxDelayMs !== undefined ? { maxDelayMs } : {}),
      ...(pollIntervalMs !== undefined ? { pollIntervalMs } : {}),
      ...(failuresBeforePolling !== undefined ? { failuresBeforePolling } : {}),
    });
    live.start();
    return () => live.stop();
  }, [enabled, url, queryClient, createEventSource, baseDelayMs, maxDelayMs, pollIntervalMs, failuresBeforePolling]);
  return state;
}
