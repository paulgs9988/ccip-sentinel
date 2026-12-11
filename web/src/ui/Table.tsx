import { useMemo, useState, type ReactNode } from "react";
import type { DataSourceValue, Tone } from "./Badge";
import type { Provenance } from "../api/types";
import { EntityIdentity, type EntityKind } from "./Entity";
import { Empty, ErrorState, Loading } from "./States";

export type SortDir = "asc" | "desc";
export interface SortState {
  id: string;
  dir: SortDir;
}

export interface Column<T> {
  id: string;
  header: ReactNode;
  cell: (row: T) => ReactNode;
  /** Makes the column sortable. */
  sortValue?: (row: T) => string | number | boolean | null | undefined;
  align?: "start" | "end";
  width?: string;
  nowrap?: boolean;
}

export interface CursorPagination {
  page: number;
  hasPrevious: boolean;
  hasNext: boolean;
  onPrevious: () => void;
  onNext: () => void;
}

export interface DataTableProps<T> {
  /** Accessible name of the table. */
  label: string;
  columns: Column<T>[];
  rows: T[] | undefined;
  rowKey: (row: T) => string;
  status: "pending" | "error" | "success";
  error?: unknown;
  onRetry?: () => void;
  /** Shown when the request succeeded with no rows. */
  empty: ReactNode;
  /** Refetching in the background (keeps rows visible, dims them). */
  fetching?: boolean;
  pagination?: CursorPagination;
  initialSort?: SortState;
  /** Controlled sort; when onSortChange is set, sorting happens on the server and rows are shown as given. */
  sort?: SortState;
  onSortChange?: (sort: SortState) => void;
  rowTone?: (row: T) => Tone | undefined;
}

function compare(a: unknown, b: unknown): number {
  if (a === b) return 0;
  if (a === null || a === undefined) return 1;
  if (b === null || b === undefined) return -1;
  if (typeof a === "number" && typeof b === "number") return a - b;
  if (typeof a === "boolean" && typeof b === "boolean") return Number(a) - Number(b);
  return String(a).localeCompare(String(b), undefined, { numeric: true });
}

/** Table for non-entity data. Chain-derived entities use EntityTable, which adds the data-source badge. */
export function DataTable<T>(props: DataTableProps<T>) {
  const { label, columns, rows, rowKey, status, error, onRetry, empty, fetching, pagination, rowTone } = props;
  const [localSort, setLocalSort] = useState<SortState | undefined>(props.initialSort);
  const serverSorted = Boolean(props.onSortChange);
  const sort = serverSorted ? props.sort : localSort;

  const sorted = useMemo(() => {
    if (!rows || serverSorted || !sort) return rows;
    const col = columns.find((c) => c.id === sort.id);
    if (!col?.sortValue) return rows;
    const get = col.sortValue;
    const out = [...rows].sort((a, b) => compare(get(a), get(b)));
    return sort.dir === "desc" ? out.reverse() : out;
  }, [rows, columns, sort, serverSorted]);

  const toggle = (id: string) => {
    const next: SortState = sort?.id === id ? { id, dir: sort.dir === "asc" ? "desc" : "asc" } : { id, dir: "asc" };
    if (props.onSortChange) props.onSortChange(next);
    else setLocalSort(next);
  };

  let body: ReactNode;
  if (status === "pending" && !rows) {
    body = <Loading label={`Loading ${label.toLowerCase()}`} />;
  } else if (status === "error" && !rows) {
    body = <ErrorState error={error} onRetry={onRetry} />;
  } else if (!sorted || sorted.length === 0) {
    body = empty;
  }

  return (
    <div className="table-wrap" data-state={body ? status : "success"}>
      {status === "error" && rows ? <ErrorState error={error} onRetry={onRetry} context="Refresh failed; showing the last loaded data" /> : null}
      <div className={`table-scroll${fetching ? " is-fetching" : ""}`} aria-busy={fetching || status === "pending" ? true : undefined}>
        <table className="table" aria-label={label}>
          <thead>
            <tr>
              {columns.map((c) => {
                const active = sort?.id === c.id;
                // Only the column the rows are sorted by carries aria-sort.
                const ariaSort = active && c.sortValue ? (sort?.dir === "asc" ? "ascending" : "descending") : undefined;
                return (
                  <th
                    key={c.id}
                    scope="col"
                    aria-sort={ariaSort}
                    className={c.align === "end" ? "is-end" : undefined}
                    style={c.width ? { width: c.width } : undefined}
                  >
                    {c.sortValue ? (
                      <button type="button" className="table__sort" onClick={() => toggle(c.id)}>
                        {c.header}
                        <span className="table__sort-mark" aria-hidden="true">
                          {active ? (sort?.dir === "asc" ? "▲" : "▼") : "↕"}
                        </span>
                      </button>
                    ) : (
                      c.header
                    )}
                  </th>
                );
              })}
            </tr>
          </thead>
          {!body && sorted ? (
            <tbody>
              {sorted.map((row) => {
                const tone = rowTone?.(row);
                return (
                  <tr key={rowKey(row)} className={tone ? `row--${tone}` : undefined}>
                    {columns.map((c) => (
                      <td key={c.id} className={[c.align === "end" ? "is-end" : "", c.nowrap ? "is-nowrap" : ""].join(" ").trim() || undefined}>
                        {c.cell(row)}
                      </td>
                    ))}
                  </tr>
                );
              })}
            </tbody>
          ) : null}
        </table>
        {body ? <div className="table__state">{body}</div> : null}
      </div>
      {pagination && (pagination.hasNext || pagination.hasPrevious) ? (
        <nav className="pager" aria-label={`${label} pages`}>
          <button type="button" className="button button--quiet" onClick={pagination.onPrevious} disabled={!pagination.hasPrevious}>
            Previous
          </button>
          <span className="pager__page">Page {pagination.page}</span>
          <button type="button" className="button button--quiet" onClick={pagination.onNext} disabled={!pagination.hasNext}>
            Next
          </button>
        </nav>
      ) : null}
    </div>
  );
}

export interface EntityColumn<T> {
  kind: EntityKind;
  header: ReactNode;
  /** Required: every chain-derived row shows where its data comes from. */
  dataSource: (row: T) => DataSourceValue;
  identity: (row: T) => ReactNode;
  provenance?: (row: T) => Provenance;
  sortValue?: (row: T) => string | number | null | undefined;
  width?: string;
}

/**
 * Table of chain-derived entities. The first column is the entity's identity,
 * always rendered with its data-source badge.
 */
export function EntityTable<T>({ entity, columns, ...rest }: DataTableProps<T> & { entity: EntityColumn<T> }) {
  const identityColumn: Column<T> = {
    id: "identity",
    header: entity.header,
    width: entity.width,
    sortValue: entity.sortValue,
    cell: (row) => (
      <EntityIdentity kind={entity.kind} dataSource={entity.dataSource(row)} provenance={entity.provenance?.(row)}>
        {entity.identity(row)}
      </EntityIdentity>
    ),
  };
  return <DataTable {...rest} columns={[identityColumn, ...columns]} />;
}

export function EmptyRows({ title, children, action }: { title: string; children?: ReactNode; action?: ReactNode }) {
  return (
    <Empty title={title} action={action}>
      {children}
    </Empty>
  );
}
