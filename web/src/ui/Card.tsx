import type { ReactNode } from "react";

/** A titled section of a page. */
export function Panel({
  title,
  actions,
  children,
  flush = false,
  id,
}: {
  title?: ReactNode;
  actions?: ReactNode;
  children: ReactNode;
  /** Remove padding so a table can sit edge to edge. */
  flush?: boolean;
  id?: string;
}) {
  return (
    <section className={`panel${flush ? " panel--flush" : ""}`} aria-labelledby={title && id ? `${id}-title` : undefined}>
      {title || actions ? (
        <header className="panel__head">
          {title ? (
            <h2 className="panel__title" id={id ? `${id}-title` : undefined}>
              {title}
            </h2>
          ) : null}
          {actions ? <div className="panel__actions">{actions}</div> : null}
        </header>
      ) : null}
      <div className="panel__body">{children}</div>
    </section>
  );
}
