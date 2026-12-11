import { createContext, useContext, useEffect, useState, type ReactNode } from "react";

/** The single source of "now" for the dashboard. Tests inject a fixed clock. */
export interface Clock {
  now(): number;
}

export const systemClock: Clock = { now: () => Date.now() };

export function fixedClock(ms: number): Clock {
  return { now: () => ms };
}

const ClockContext = createContext<Clock>(systemClock);

export function ClockProvider({ clock, children }: { clock: Clock; children: ReactNode }) {
  return <ClockContext.Provider value={clock}>{children}</ClockContext.Provider>;
}

export function useClock(): Clock {
  return useContext(ClockContext);
}

/** Current time from the injected clock, refreshed every `refreshMs`. */
export function useNow(refreshMs = 15_000): number {
  const clock = useClock();
  const [state, setState] = useState(() => ({ clock, now: clock.now() }));
  if (state.clock !== clock) setState({ clock, now: clock.now() });
  useEffect(() => {
    const id = setInterval(() => setState({ clock, now: clock.now() }), refreshMs);
    return () => clearInterval(id);
  }, [clock, refreshMs]);
  return state.clock === clock ? state.now : clock.now();
}
