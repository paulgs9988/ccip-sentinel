import { Navigate, useLocation } from "react-router";
import type { MessageFlag, MessageState } from "../api/types";
import { MessagesPage } from "./MessagesPage";

export type MessagePreset = "pending" | "delayed" | "failed";

export interface PresetDefinition {
  title: string;
  description: string;
  label: string;
  emptyTitle: string;
  emptyDescription: string;
  states: MessageState[];
  flags: MessageFlag[];
}

/** The named message views and their exact API filters. Stalled implies delayed under execution-delay/v1. */
export const MESSAGE_PRESETS: Record<MessagePreset, PresetDefinition> = {
  pending: {
    title: "Not executed messages",
    description: "Messages in sent, source-finalized, committed, or failed states. Failed executions are included here and also have their own Failed view.",
    label: "Not executed: sent, source finalized, committed, or failed",
    emptyTitle: "No not-executed messages",
    emptyDescription: "No messages in the sent, source-finalized, committed, or failed states were found",
    states: ["sent", "source_finalized", "committed", "failed"],
    flags: [],
  },
  delayed: {
    title: "Delayed or stalled messages",
    description: "Ready messages known to be beyond the lane's delay threshold; stalled messages are included because they are delayed too.",
    label: "Delayed, including stalled",
    emptyTitle: "No delayed or stalled messages",
    emptyDescription: "No messages beyond the lane's delay threshold were found",
    states: [],
    flags: ["delayed"],
  },
  failed: {
    title: "Failed messages",
    description: "Messages whose latest canonical execution attempt failed and has not been followed by a success.",
    label: "Failed",
    emptyTitle: "No failed messages",
    emptyDescription: "No messages with an unresolved failed execution were found",
    states: ["failed"],
    flags: [],
  },
};

export function presetSearch(search: string, preset: MessagePreset): string {
  const definition = MESSAGE_PRESETS[preset];
  const params = new URLSearchParams(search);
  if (definition.states.length) params.delete("state");
  if (definition.flags.length) params.delete("flag");
  if (params.get("sort") === "updatedAt_desc") params.delete("sort");
  for (const state of definition.states) params.append("state", state);
  for (const flag of definition.flags) params.append("flag", flag);
  return params.toString();
}

export function MessagePresetPage({ preset }: { preset: MessagePreset }) {
  const location = useLocation();
  const canonical = presetSearch(location.search, preset);
  if (location.search.replace(/^\?/, "") !== canonical) {
    return <Navigate replace to={{ pathname: location.pathname, search: canonical ? `?${canonical}` : "" }} />;
  }
  const definition = MESSAGE_PRESETS[preset];
  return <MessagesPage title={definition.title} description={definition.description} fixedPreset={definition} />;
}
