import { QueryClient, QueryObserver } from "@tanstack/react-query";
import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { backoffDelay, LiveUpdates, useLiveUpdates, type EventSourceLike, type StreamState } from "./stream";

class FakeEventSource implements EventSourceLike {
  static instances: FakeEventSource[] = [];
  onopen: ((ev: Event) => unknown) | null = null;
  onerror: ((ev: Event) => unknown) | null = null;
  closed = false;
  private listeners = new Map<string, ((ev: MessageEvent<string>) => void)[]>();
  constructor(readonly url: string) {
    FakeEventSource.instances.push(this);
  }
  addEventListener(type: string, listener: (ev: MessageEvent<string>) => void) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
  }
  close() {
    this.closed = true;
  }
  open() {
    this.onopen?.(new Event("open"));
  }
  fail() {
    this.onerror?.(new Event("error"));
  }
  emit(type: string, data: unknown) {
    for (const l of this.listeners.get(type) ?? []) l(new MessageEvent(type, { data: typeof data === "string" ? data : JSON.stringify(data) }));
  }
}

const factory = (url: string) => new FakeEventSource(url);
const latest = () => FakeEventSource.instances[FakeEventSource.instances.length - 1]!;

function setup(overrides: Partial<ConstructorParameters<typeof LiveUpdates>[0]> = {}) {
  const queryClient = new QueryClient();
  const invalidate = vi.spyOn(queryClient, "invalidateQueries");
  const states: StreamState[] = [];
  const live = new LiveUpdates({
    url: "http://api.test/api/v1/stream",
    queryClient,
    createEventSource: factory,
    random: () => 0,
    baseDelayMs: 1_000,
    maxDelayMs: 8_000,
    pollIntervalMs: 15_000,
    failuresBeforePolling: 3,
    onStateChange: (s) => states.push(s),
    ...overrides,
  });
  return { queryClient, invalidate, states, live };
}

beforeEach(() => {
  vi.useFakeTimers();
  FakeEventSource.instances = [];
});

afterEach(() => {
  vi.useRealTimers();
});

describe("backoffDelay", () => {
  it("doubles per attempt, caps at the maximum and jitters between half and all of it", () => {
    expect(backoffDelay(1, 1_000, 8_000, () => 0)).toBe(500);
    expect(backoffDelay(1, 1_000, 8_000, () => 0.999999)).toBe(1_000);
    expect(backoffDelay(3, 1_000, 8_000, () => 0)).toBe(2_000);
    expect(backoffDelay(10, 1_000, 8_000, () => 0)).toBe(4_000);
    expect(backoffDelay(10, 1_000, 8_000, () => 0.999999)).toBe(8_000);
  });
});

describe("LiveUpdates", () => {
  it("invalidates only the queries a hint refers to", () => {
    const { queryClient, live } = setup();
    const id = `0x${"a".repeat(64)}`;
    queryClient.setQueryData(["messages", "detail", id], { ok: true });
    queryClient.setQueryData(["messages", "detail", `0x${"b".repeat(64)}`], { ok: true });
    queryClient.setQueryData(["messages", "list", {}], { items: [] });
    queryClient.setQueryData(["chains", "list"], { items: [] });
    live.start();
    latest().open();
    latest().emit("message.updated", { messageId: id, laneId: "5009297550715157269-4949039107694359620" });

    const stale = (key: unknown[]) => queryClient.getQueryState(key)?.isInvalidated;
    expect(stale(["messages", "detail", id])).toBe(true);
    expect(stale(["messages", "list", {}])).toBe(true);
    expect(stale(["messages", "detail", `0x${"b".repeat(64)}`])).toBe(false);
    expect(stale(["chains", "list"])).toBe(false);
    live.stop();
  });

  it("refetches everything on resync and every message list on messages.changed", () => {
    const { queryClient, live } = setup();
    queryClient.setQueryData(["messages", "detail", `0x${"a".repeat(64)}`], { ok: true });
    queryClient.setQueryData(["messages", "list", {}], { items: [] });
    queryClient.setQueryData(["chains", "list"], { items: [] });
    live.start();
    latest().open();
    const stale = (key: unknown[]) => queryClient.getQueryState(key)?.isInvalidated;

    latest().emit("messages.changed", { laneId: "5009297550715157269-4949039107694359620", count: 42 });
    expect(stale(["messages", "list", {}])).toBe(true);
    expect(stale(["messages", "detail", `0x${"a".repeat(64)}`])).toBe(true);
    expect(stale(["chains", "list"])).toBe(false);

    latest().emit("resync", {});
    expect(stale(["chains", "list"])).toBe(true);
    live.stop();
  });

  it("reads the message list again every 30 seconds while the stream is open, with no hint", async () => {
    const { queryClient, live, invalidate } = setup();
    let fetches = 0;
    const observer = new QueryObserver(queryClient, {
      queryKey: ["messages", "list", {}],
      queryFn: () => {
        fetches += 1;
        return { items: [], nextCursor: null };
      },
      staleTime: Infinity,
    });
    const unsubscribe = observer.subscribe(() => {});
    await vi.advanceTimersByTimeAsync(0);
    expect(fetches).toBe(1);
    live.start();
    latest().open();
    await vi.advanceTimersByTimeAsync(29_999);
    expect(fetches).toBe(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(fetches).toBe(2);
    await vi.advanceTimersByTimeAsync(30_000);
    expect(fetches).toBe(3);
    // Once the stream drops, the timer stops with it, while the reconnection is still pending.
    invalidate.mockClear();
    latest().fail();
    expect(live.state).toBe("reconnecting");
    await vi.advanceTimersByTimeAsync(120_000);
    expect(fetches).toBe(3);
    expect(invalidate.mock.calls.filter((c) => c[0]?.queryKey !== undefined)).toEqual([]);
    live.stop();
    unsubscribe();
  });

  it("stops the 30-second refresh on stop() while the stream is open", async () => {
    const { live, invalidate } = setup();
    live.start();
    latest().open();
    invalidate.mockClear();
    live.stop();
    expect(latest().closed).toBe(true);
    await vi.advanceTimersByTimeAsync(120_000);
    expect(invalidate).not.toHaveBeenCalled();
    expect(FakeEventSource.instances).toHaveLength(1);
  });

  it("refreshes only the queries that depend on flags on that timer", async () => {
    const { live, invalidate } = setup();
    live.start();
    latest().open();
    invalidate.mockClear();
    await vi.advanceTimersByTimeAsync(30_000);
    expect(invalidate.mock.calls.map((c) => c[0]?.queryKey)).toEqual([["messages"], ["stats", "overview"], ["lanes"]]);
    live.stop();
  });

  it("ignores malformed hint payloads", () => {
    const { invalidate, live } = setup();
    live.start();
    latest().open();
    latest().emit("chain.updated", "not json");
    expect(invalidate).not.toHaveBeenCalled();
    live.stop();
  });

  it("reconnects with capped exponential backoff after the stream drops", () => {
    const { states, live } = setup({ failuresBeforePolling: 10 });
    live.start();
    expect(FakeEventSource.instances).toHaveLength(1);
    latest().open();
    expect(live.state).toBe("open");

    latest().fail();
    expect(live.state).toBe("reconnecting");
    expect(FakeEventSource.instances[0]!.closed).toBe(true);
    vi.advanceTimersByTime(499);
    expect(FakeEventSource.instances).toHaveLength(1);
    vi.advanceTimersByTime(1);
    expect(FakeEventSource.instances).toHaveLength(2);

    // Second consecutive failure waits twice as long.
    latest().fail();
    vi.advanceTimersByTime(999);
    expect(FakeEventSource.instances).toHaveLength(2);
    vi.advanceTimersByTime(1);
    expect(FakeEventSource.instances).toHaveLength(3);

    // Many failures never wait longer than the cap.
    for (let i = 0; i < 6; i++) {
      latest().fail();
      vi.advanceTimersByTime(4_000);
    }
    expect(FakeEventSource.instances).toHaveLength(9);

    latest().open();
    expect(live.state).toBe("open");
    expect(states).toEqual(["open", "reconnecting", "open"]);
    live.stop();
  });

  it("falls back to polling after repeated failures and stops polling once the stream recovers", () => {
    const { invalidate, live } = setup();
    live.start();
    latest().fail();
    vi.advanceTimersByTime(500);
    latest().fail();
    vi.advanceTimersByTime(1_000);
    expect(live.state).toBe("reconnecting");
    latest().fail();
    expect(live.state).toBe("polling");

    invalidate.mockClear();
    vi.advanceTimersByTime(15_000);
    // One poll refresh; the retry (2 s) also fired and opened a new connection attempt.
    expect(invalidate).toHaveBeenCalledTimes(1);
    expect(invalidate).toHaveBeenCalledWith();
    vi.advanceTimersByTime(15_000);
    expect(invalidate).toHaveBeenCalledTimes(2);

    latest().open();
    expect(live.state).toBe("open");
    // Catch-up refresh on recovery, then no more polling: only the refresh of the queries that depend on flags.
    expect(invalidate).toHaveBeenCalledTimes(3);
    vi.advanceTimersByTime(60_000);
    expect(invalidate.mock.calls.filter((c) => c.length === 0)).toHaveLength(3);
    expect(invalidate.mock.calls.slice(3).every((c) => c[0]?.queryKey !== undefined)).toBe(true);
    live.stop();
  });

  it("polls from the start when the environment has no EventSource", () => {
    const { invalidate, live } = setup({ createEventSource: null });
    live.start();
    expect(live.state).toBe("polling");
    vi.advanceTimersByTime(45_000);
    expect(invalidate).toHaveBeenCalledTimes(3);
    live.stop();
    vi.advanceTimersByTime(45_000);
    expect(invalidate).toHaveBeenCalledTimes(3);
  });

  it("stops retrying after stop()", () => {
    const { live } = setup();
    live.start();
    latest().fail();
    live.stop();
    vi.advanceTimersByTime(60_000);
    expect(FakeEventSource.instances).toHaveLength(1);
  });
});

describe("useLiveUpdates", () => {
  it("reports the connection state and closes the stream on unmount", () => {
    const queryClient = new QueryClient();
    const { result, unmount } = renderHook(() =>
      useLiveUpdates({ url: "http://api.test/api/v1/stream", queryClient, createEventSource: factory, random: () => 0 }),
    );
    expect(result.current).toBe("connecting");
    act(() => latest().open());
    expect(result.current).toBe("open");
    act(() => latest().fail());
    expect(result.current).toBe("reconnecting");
    act(() => {
      vi.advanceTimersByTime(500);
    });
    const second = latest();
    expect(FakeEventSource.instances).toHaveLength(2);
    unmount();
    expect(second.closed).toBe(true);
  });
});
