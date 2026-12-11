export type ApiMode = "mock" | "http";

export interface AppConfig {
  /** Origin and optional path prefix of the API; requests go to `${apiBaseUrl}/api/v1/...`. */
  apiBaseUrl: string;
  /** "mock" when responses come from the in-browser mock API rather than a server. */
  apiMode: ApiMode;
}

function resolveBaseUrl(raw: string | undefined): string {
  const trimmed = (raw ?? "").trim().replace(/\/+$/, "");
  if (trimmed) return trimmed;
  return typeof window === "undefined" ? "http://localhost" : window.location.origin;
}

export function readConfig(env: Record<string, string | boolean | undefined> = import.meta.env): AppConfig {
  const mode = env.VITE_API_MODE === "mock" || env.MODE === "test" ? "mock" : "http";
  return {
    apiBaseUrl: resolveBaseUrl(typeof env.VITE_API_BASE_URL === "string" ? env.VITE_API_BASE_URL : undefined),
    apiMode: mode,
  };
}

export const config: AppConfig = readConfig();
