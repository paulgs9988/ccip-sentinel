import type { ReactNode } from "react";

export interface Option {
  value: string;
  label: string;
}

export function SelectField({
  label,
  value,
  options,
  onChange,
  allLabel = "All",
}: {
  label: string;
  value: string;
  options: Option[];
  onChange: (value: string) => void;
  /** Label of the empty choice; pass null to require a value. */
  allLabel?: string | null;
}) {
  return (
    <label className="field">
      <span className="field__label">{label}</span>
      <select className="field__control" value={value} onChange={(e) => onChange(e.target.value)}>
        {allLabel !== null ? <option value="">{allLabel}</option> : null}
        {options.map((o) => (
          <option key={o.value} value={o.value}>
            {o.label}
          </option>
        ))}
      </select>
    </label>
  );
}

export function CheckboxGroup({
  legend,
  options,
  values,
  onChange,
  disabled = false,
}: {
  legend: string;
  options: Option[];
  values: string[];
  onChange: (values: string[]) => void;
  disabled?: boolean;
}) {
  return (
    <fieldset className="field field--group" disabled={disabled}>
      <legend className="field__label">{legend}</legend>
      <div className="chips">
        {options.map((o) => {
          const checked = values.includes(o.value);
          return (
            <label key={o.value} className={`chip${checked ? " is-checked" : ""}`}>
              <input
                type="checkbox"
                checked={checked}
                onChange={() => onChange(checked ? values.filter((v) => v !== o.value) : [...values, o.value])}
              />
              <span>{o.label}</span>
            </label>
          );
        })}
      </div>
    </fieldset>
  );
}

export function FilterBar({ children, onReset, active }: { children: ReactNode; onReset?: () => void; active?: boolean }) {
  return (
    <div className="filters" role="search">
      {children}
      {onReset && active ? (
        <button type="button" className="button button--quiet filters__reset" onClick={onReset}>
          Clear filters
        </button>
      ) : null}
    </div>
  );
}
