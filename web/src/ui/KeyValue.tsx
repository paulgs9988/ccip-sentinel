import type { ReactNode } from "react";

export interface KeyValueItem {
  label: ReactNode;
  value: ReactNode;
  hint?: ReactNode;
}

/** A definition list for properties of one thing. */
export function KeyValueList({ items, columns = 1 }: { items: KeyValueItem[]; columns?: 1 | 2 | 3 }) {
  return (
    <dl className={`kv kv--cols-${columns}`}>
      {items.map((item, i) => (
        <div className="kv__row" key={i}>
          <dt className="kv__label">{item.label}</dt>
          <dd className="kv__value">
            {item.value}
            {item.hint ? <div className="kv__hint">{item.hint}</div> : null}
          </dd>
        </div>
      ))}
    </dl>
  );
}
