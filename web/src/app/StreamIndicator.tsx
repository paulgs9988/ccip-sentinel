import type { StreamState } from "../api/stream";
import { useStreamState } from "./providers";

const LABEL: Record<StreamState, { text: string; explain: string }> = {
  connecting: { text: "Connecting", explain: "Opening the live update stream." },
  open: { text: "Live updates", explain: "Change hints are arriving; views refresh when their data changes." },
  reconnecting: { text: "Reconnecting", explain: "The live update stream dropped. Retrying with backoff." },
  polling: {
    text: "Polling",
    explain: "The live update stream is unavailable. Views refresh on a fixed interval while the stream is retried.",
  },
};

export function StreamIndicator() {
  const state = useStreamState();
  const l = LABEL[state];
  return (
    <span className={`stream stream--${state}`} role="status" title={l.explain} data-stream-state={state}>
      <span className="stream__dot" aria-hidden="true" />
      <span>{l.text}</span>
      <span className="visually-hidden">. {l.explain}</span>
    </span>
  );
}
