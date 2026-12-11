import type { ReactNode } from "react";
import type { Tone } from "./Badge";

export interface TimelineItem {
  id: string;
  title: ReactNode;
  tone: Tone;
  /** Short status text, always shown with the marker so state is never colour alone. */
  statusLabel: string;
  meta?: ReactNode;
  children?: ReactNode;
}

/** A vertical sequence of stages, in order. */
export function Timeline({ items, label }: { items: TimelineItem[]; label: string }) {
  return (
    <ol className="timeline" aria-label={label}>
      {items.map((item) => (
        <li key={item.id} className={`timeline__item timeline__item--${item.tone}`}>
          <span className="timeline__marker" aria-hidden="true" />
          <div className="timeline__content">
            <div className="timeline__head">
              <span className="timeline__title">{item.title}</span>
              <span className={`timeline__status tone--${item.tone}`}>{item.statusLabel}</span>
              {item.meta ? <span className="timeline__meta">{item.meta}</span> : null}
            </div>
            {item.children ? <div className="timeline__body">{item.children}</div> : null}
          </div>
        </li>
      ))}
    </ol>
  );
}
