import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { createContext, useContext, useState, type ReactNode } from "react";
import { apiUrl } from "../api/client";
import { ApiError } from "../api/errors";
import { defaultEventSourceFactory, useLiveUpdates, type EventSourceFactory, type StreamState } from "../api/stream";
import { ClockProvider, systemClock, type Clock } from "../ui/clock";
import { ToastProvider } from "../ui/Toast";

export function createQueryClient(options: { retry?: boolean } = {}): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 10_000,
        refetchOnWindowFocus: true,
        retry:
          options.retry === false
            ? false
            : (count, error) => !(error instanceof ApiError && error.isClientError) && count < 2,
      },
    },
  });
}

const StreamStateContext = createContext<StreamState>("connecting");

export function useStreamState(): StreamState {
  return useContext(StreamStateContext);
}

function LiveUpdatesBridge({
  queryClient,
  createEventSource,
  enabled,
  children,
}: {
  queryClient: QueryClient;
  createEventSource: EventSourceFactory | null;
  enabled: boolean;
  children: ReactNode;
}) {
  const state = useLiveUpdates({ url: apiUrl("/api/v1/stream"), queryClient, createEventSource, enabled });
  return <StreamStateContext.Provider value={state}>{children}</StreamStateContext.Provider>;
}

export interface AppProvidersProps {
  children: ReactNode;
  queryClient?: QueryClient;
  clock?: Clock;
  /** Override the EventSource factory; null forces polling. */
  createEventSource?: EventSourceFactory | null;
  liveUpdates?: boolean;
}

export function AppProviders({ children, queryClient, clock = systemClock, createEventSource, liveUpdates = true }: AppProvidersProps) {
  const [client] = useState(() => queryClient ?? createQueryClient());
  const [factory] = useState(() => (createEventSource === undefined ? defaultEventSourceFactory() : createEventSource));
  return (
    <QueryClientProvider client={client}>
      <ClockProvider clock={clock}>
        <ToastProvider>
          <LiveUpdatesBridge queryClient={client} createEventSource={factory} enabled={liveUpdates}>
            {children}
          </LiveUpdatesBridge>
        </ToastProvider>
      </ClockProvider>
    </QueryClientProvider>
  );
}
