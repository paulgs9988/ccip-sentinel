import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router";
import { describe, expect, it, vi } from "vitest";
import { ApiError } from "../api/errors";
import { ToastProvider } from "./Toast";
import { DataTable, EmptyRows, EntityTable, type Column } from "./Table";

interface Row {
  id: string;
  name: string;
  count: number;
}

const rows: Row[] = [
  { id: "a", name: "Alpha", count: 3 },
  { id: "b", name: "Bravo", count: 10 },
  { id: "c", name: "Charlie", count: 1 },
];

const columns: Column<Row>[] = [
  { id: "name", header: "Name", sortValue: (r) => r.name, cell: (r) => r.name },
  { id: "count", header: "Count", align: "end", sortValue: (r) => r.count, cell: (r) => r.count },
];

function renderTable(props: Partial<Parameters<typeof DataTable<Row>>[0]> = {}) {
  return render(
    <ToastProvider>
      <DataTable<Row>
        label="Things"
        columns={columns}
        rows={rows}
        rowKey={(r) => r.id}
        status="success"
        empty={<EmptyRows title="Nothing here" />}
        {...props}
      />
    </ToastProvider>,
  );
}

const bodyNames = () =>
  within(screen.getByRole("table", { name: "Things" }))
    .getAllByRole("row")
    .slice(1)
    .map((r) => within(r).getAllByRole("cell")[0]!.textContent);

describe("DataTable", () => {
  it("shows a loading state while the first page loads", () => {
    renderTable({ rows: undefined, status: "pending" });
    expect(screen.getByText(/Loading things/).closest("[role=status]")).toBeInTheDocument();
    expect(screen.getByRole("table", { name: "Things" })).toBeInTheDocument();
  });

  it("shows the empty state when there are no rows", () => {
    renderTable({ rows: [] });
    expect(screen.getByText("Nothing here")).toBeInTheDocument();
  });

  it("shows the error with a retry action", async () => {
    const onRetry = vi.fn();
    renderTable({
      rows: undefined,
      status: "error",
      error: new ApiError({ status: 503, title: "Service Unavailable", requestId: "req-t-1", isProblem: true }),
      onRetry,
    });
    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent("Service Unavailable");
    expect(alert).toHaveTextContent("req-t-1");
    await userEvent.click(within(alert).getByRole("button", { name: "Try again" }));
    expect(onRetry).toHaveBeenCalledOnce();
  });

  it("keeps showing loaded rows when a refresh fails", () => {
    renderTable({ status: "error", error: new Error("offline") });
    expect(screen.getByRole("alert")).toHaveTextContent("Refresh failed");
    expect(bodyNames()).toEqual(["Alpha", "Bravo", "Charlie"]);
  });

  it("sorts by a column and reports it with aria-sort", async () => {
    renderTable();
    const countHeader = screen.getByRole("columnheader", { name: /Count/ });
    const nameHeader = screen.getByRole("columnheader", { name: /Name/ });
    expect(countHeader).not.toHaveAttribute("aria-sort");
    expect(nameHeader).not.toHaveAttribute("aria-sort");
    await userEvent.click(within(countHeader).getByRole("button"));
    expect(countHeader).toHaveAttribute("aria-sort", "ascending");
    expect(nameHeader).not.toHaveAttribute("aria-sort");
    expect(bodyNames()).toEqual(["Charlie", "Alpha", "Bravo"]);
    await userEvent.click(within(countHeader).getByRole("button"));
    expect(countHeader).toHaveAttribute("aria-sort", "descending");
    expect(bodyNames()).toEqual(["Bravo", "Alpha", "Charlie"]);
  });

  it("never marks a column that cannot be sorted", () => {
    renderTable({
      columns: [columns[0]!, { id: "plain", header: "Plain", cell: (r: Row) => r.id }],
      sort: { id: "plain", dir: "asc" },
      onSortChange: vi.fn(),
    });
    expect(screen.getByRole("columnheader", { name: "Plain" })).not.toHaveAttribute("aria-sort");
    expect(screen.getByRole("columnheader", { name: /Name/ })).not.toHaveAttribute("aria-sort");
  });

  it("delegates sorting when controlled", async () => {
    const onSortChange = vi.fn();
    renderTable({ sort: { id: "name", dir: "desc" }, onSortChange });
    expect(screen.getByRole("columnheader", { name: /Name/ })).toHaveAttribute("aria-sort", "descending");
    expect(screen.getByRole("columnheader", { name: /Count/ })).not.toHaveAttribute("aria-sort");
    expect(bodyNames()).toEqual(["Alpha", "Bravo", "Charlie"]);
    await userEvent.click(within(screen.getByRole("columnheader", { name: /Name/ })).getByRole("button"));
    expect(onSortChange).toHaveBeenCalledWith({ id: "name", dir: "asc" });
  });

  it("pages with Previous and Next", async () => {
    const onNext = vi.fn();
    const onPrevious = vi.fn();
    renderTable({ pagination: { page: 1, hasPrevious: false, hasNext: true, onNext, onPrevious } });
    const pager = screen.getByRole("navigation", { name: "Things pages" });
    expect(within(pager).getByRole("button", { name: "Previous" })).toBeDisabled();
    await userEvent.click(within(pager).getByRole("button", { name: "Next" }));
    expect(onNext).toHaveBeenCalledOnce();
    expect(pager).toHaveTextContent("Page 1");
  });
});

describe("EntityTable", () => {
  it("renders the identity column with the row's data-source badge", () => {
    render(
      <MemoryRouter>
        <EntityTable<Row>
          label="Things"
          entity={{ kind: "chain", header: "Chain", dataSource: (r) => (r.id === "b" ? "simulated" : "live"), identity: (r) => r.name }}
          columns={columns.slice(1)}
          rows={rows}
          rowKey={(r) => r.id}
          status="success"
          empty={<EmptyRows title="Nothing" />}
        />
      </MemoryRouter>,
    );
    const bravo = screen.getByText("Bravo").closest("[data-entity]")!;
    expect(bravo.querySelector("[data-source-badge]")).toHaveTextContent("Simulated");
    const alpha = screen.getByText("Alpha").closest("[data-entity]")!;
    expect(alpha.querySelector("[data-source-badge]")).toHaveTextContent("Live");
  });
});
