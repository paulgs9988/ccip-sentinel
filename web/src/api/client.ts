import createClient, { type Client } from "openapi-fetch";
import { config } from "../config";
import { ApiError, asApiError, toApiError } from "./errors";
import type { paths } from "./schema";

export type ApiClient = Client<paths>;

let client: ApiClient | undefined;

/** The single API client. The base URL comes from configuration (VITE_API_BASE_URL). */
export function api(): ApiClient {
  client ??= createClient<paths>({
    baseUrl: config.apiBaseUrl,
    headers: { Accept: "application/json, application/problem+json" },
    querySerializer: { array: { style: "form", explode: true } },
  });
  return client;
}

type Result<D> = { data?: D; error?: unknown; response: Response };

/**
 * Resolves an openapi-fetch call to its data or throws an ApiError carrying the
 * Problem details and request id.
 */
export async function unwrap<D>(call: Promise<Result<D>>): Promise<D> {
  let result: Result<D>;
  try {
    result = await call;
  } catch (err) {
    throw asApiError(err);
  }
  const { data, error, response } = result;
  if (!response.ok || error !== undefined) {
    throw toApiError(error, response);
  }
  if (data === undefined) {
    throw new ApiError({
      status: response.status,
      title: "Empty response",
      detail: "The server returned no body.",
      requestId: response.headers.get("X-Request-Id") ?? undefined,
      isProblem: false,
    });
  }
  return data;
}

/** URL of an API path, for consumers that cannot use fetch (EventSource). */
export function apiUrl(path: string): string {
  return `${config.apiBaseUrl}${path}`;
}
