import { Component, type ErrorInfo, type ReactNode } from "react";
import { asApiError } from "../api/errors";
import { CopyableHash } from "./Hash";

export function Loading({ label = "Loading" }: { label?: string }) {
  return (
    <div className="state state--loading" role="status" aria-live="polite">
      <span className="spinner" aria-hidden="true" />
      <span>{label}…</span>
    </div>
  );
}

export function Empty({ title, children, action }: { title: string; children?: ReactNode; action?: ReactNode }) {
  return (
    <div className="state state--empty">
      <p className="state__title">{title}</p>
      {children ? <div className="state__text">{children}</div> : null}
      {action ? <div className="state__action">{action}</div> : null}
    </div>
  );
}

/**
 * Renders any failure. API problems show their title, detail, HTTP status and
 * request id so the on-call engineer can quote it when searching logs.
 */
export function ErrorState({ error, onRetry, context }: { error: unknown; onRetry?: () => void; context?: string }) {
  const e = asApiError(error);
  return (
    <div className="state state--error" role="alert">
      <p className="state__title">
        {context ? `${context}: ` : ""}
        {e.title}
        {e.status ? <span className="state__status"> (HTTP {e.status})</span> : null}
      </p>
      {e.detail ? <p className="state__text">{e.detail}</p> : null}
      {e.requestId ? (
        <p className="state__meta" data-request-id={e.requestId}>
          Request id <CopyableHash value={e.requestId} label="request id" full />
        </p>
      ) : (
        <p className="state__meta">No request id: the request did not reach the API.</p>
      )}
      {onRetry ? (
        <div className="state__action">
          <button type="button" className="button" onClick={onRetry}>
            Try again
          </button>
        </div>
      ) : null}
    </div>
  );
}

interface BoundaryState {
  error: unknown;
}

/** Catches render errors so one broken view never blanks the whole dashboard. */
export class ErrorBoundary extends Component<{ children: ReactNode; resetKey?: unknown }, BoundaryState> {
  override state: BoundaryState = { error: null };

  static getDerivedStateFromError(error: unknown): BoundaryState {
    return { error };
  }

  override componentDidCatch(error: unknown, info: ErrorInfo): void {
    console.error("View failed to render", error, info.componentStack);
  }

  override componentDidUpdate(prev: { resetKey?: unknown }): void {
    if (this.state.error && prev.resetKey !== this.props.resetKey) this.setState({ error: null });
  }

  override render() {
    if (this.state.error) {
      return (
        <div className="state state--error" role="alert">
          <p className="state__title">This view failed to render</p>
          <p className="state__text">
            {this.state.error instanceof Error ? this.state.error.message : String(this.state.error)}
          </p>
          <div className="state__action">
            <button type="button" className="button" onClick={() => this.setState({ error: null })}>
              Render again
            </button>
          </div>
        </div>
      );
    }
    return this.props.children;
  }
}
