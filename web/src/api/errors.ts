import type { Problem } from "./types";

/**
 * Error raised for every failed API call. Problem responses (RFC 9457) keep their
 * fields; network failures and non-Problem bodies are normalised into the same shape
 * so the UI has one thing to render.
 */
export class ApiError extends Error {
  readonly status: number;
  readonly title: string;
  readonly detail: string | undefined;
  readonly type: string;
  readonly instance: string | undefined;
  /** From the Problem body, falling back to the X-Request-Id response header. */
  readonly requestId: string | undefined;
  readonly isProblem: boolean;

  constructor(init: {
    status: number;
    title: string;
    detail?: string | undefined;
    type?: string | undefined;
    instance?: string | undefined;
    requestId?: string | undefined;
    isProblem: boolean;
  }) {
    super(init.detail ? `${init.title}: ${init.detail}` : init.title);
    this.name = "ApiError";
    this.status = init.status;
    this.title = init.title;
    this.detail = init.detail;
    this.type = init.type ?? "about:blank";
    this.instance = init.instance;
    this.requestId = init.requestId;
    this.isProblem = init.isProblem;
  }

  get isClientError(): boolean {
    return this.status >= 400 && this.status < 500;
  }
}

export function isProblem(value: unknown): value is Problem {
  if (typeof value !== "object" || value === null) return false;
  const v = value as Record<string, unknown>;
  return typeof v.title === "string" && typeof v.status === "number" && typeof v.type === "string";
}

export function toApiError(body: unknown, response: Response | undefined): ApiError {
  const headerId = response?.headers.get("X-Request-Id") ?? undefined;
  if (isProblem(body)) {
    return new ApiError({
      status: body.status,
      title: body.title,
      detail: body.detail,
      type: body.type,
      instance: body.instance,
      requestId: body.requestId || headerId,
      isProblem: true,
    });
  }
  const status = response?.status ?? 0;
  return new ApiError({
    status,
    title: status ? `HTTP ${status}` : "Network error",
    detail:
      typeof body === "string" && body
        ? body.slice(0, 300)
        : status
          ? "The server returned an unexpected response."
          : "The API could not be reached.",
    requestId: headerId,
    isProblem: false,
  });
}

export function asApiError(err: unknown): ApiError {
  if (err instanceof ApiError) return err;
  const message = err instanceof Error ? err.message : String(err);
  return new ApiError({ status: 0, title: "Network error", detail: message, isProblem: false });
}
