import { useCallback, useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router";
import { useChains } from "../api/queries";
import type { Chain } from "../api/types";

export function useDocumentTitle(title: string): void {
  useEffect(() => {
    document.title = title ? `${title} · CCIP Sentinel` : "CCIP Sentinel";
  }, [title]);
}

/** Chains keyed by selector, for rows that only carry a selector. */
export function useChainIndex() {
  const chains = useChains();
  const index = useMemo(() => new Map((chains.data?.items ?? []).map((c) => [c.selector, c] as const)), [chains.data]);
  const nameOf = useCallback((selector: string): string => index.get(selector)?.displayName ?? selector, [index]);
  return { chains, index, nameOf, list: chains.data?.items ?? ([] as Chain[]) };
}

/** Filter state kept in the URL so views can be linked and reloaded. */
export function useSearchState() {
  const [params, setParams] = useSearchParams();
  const get = useCallback((k: string) => params.get(k) ?? "", [params]);
  const getAll = useCallback((k: string) => params.getAll(k), [params]);
  const setMany = useCallback(
    (values: Record<string, string | string[]>) => {
      setParams(
        (prev) => {
          const next = new URLSearchParams(prev);
          for (const [k, value] of Object.entries(values)) {
            next.delete(k);
            for (const v of Array.isArray(value) ? value : [value]) if (v) next.append(k, v);
          }
          return next;
        },
        { replace: true },
      );
    },
    [setParams],
  );
  const set = useCallback((k: string, value: string | string[]) => setMany({ [k]: value }), [setMany]);
  const clear = useCallback(() => setParams(new URLSearchParams(), { replace: true }), [setParams]);
  return { params, get, getAll, set, setMany, clear, active: params.toString() !== "" };
}

/**
 * Cursor pagination state: a stack of cursors so Previous works with opaque
 * forward-only cursors. Resets when `resetKey` (the filters) changes.
 */
/** Whether a page has a next one: its nextCursor is not null. An empty or short page can still have one. */
export function hasNextPage(page: { nextCursor: string | null } | undefined): boolean {
  return page !== undefined && page.nextCursor !== null;
}

export function useCursorPages(resetKey: string) {
  const [state, setState] = useState<{ key: string; stack: (string | undefined)[] }>({ key: resetKey, stack: [undefined] });
  const stack = state.key === resetKey ? state.stack : [undefined];
  const cursor = stack[stack.length - 1];
  return {
    cursor,
    page: stack.length,
    hasPrevious: stack.length > 1,
    /** Moves to the page a nextCursor names. A list has ended only when nextCursor is null (ARCHITECTURE.md 28.1). */
    next: (nextCursor: string | null | undefined) => {
      if (nextCursor !== null && nextCursor !== undefined) setState({ key: resetKey, stack: [...stack, nextCursor] });
    },
    previous: () => setState({ key: resetKey, stack: stack.length > 1 ? stack.slice(0, -1) : stack }),
  };
}
