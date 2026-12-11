import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it } from "vitest";
import type { DataMode, DataSource } from "../api/types";
import { DataModeTag, DataSourceBadge, MockApiMarker, ProvenanceBadge } from "./Badge";
import { binsFromCumulative, Histogram, Sparkline } from "./charts";
import { ClockProvider, fixedClock } from "./clock";
import { formatDuration, formatRelative, truncateMiddle } from "./format";
import { RelativeTime } from "./RelativeTime";
import { StatusPill } from "./StatusPill";
import { Tabs } from "./Tabs";
import { ThemeSelect } from "./theme";

const NOW = Date.UTC(2026, 0, 15, 12, 0, 0);

describe("formatting", () => {
  it("formats durations compactly", () => {
    expect(formatDuration(0.25)).toBe("250ms");
    expect(formatDuration(45)).toBe("45s");
    expect(formatDuration(725)).toBe("12m 5s");
    expect(formatDuration(3 * 3600 + 20 * 60)).toBe("3h 20m");
    expect(formatDuration(52 * 3600)).toBe("2d 4h");
    expect(formatDuration(null)).toBe("–");
  });

  it("formats relative times against a given clock", () => {
    expect(formatRelative("2026-01-15T11:57:00Z", NOW)).toBe("3m ago");
    expect(formatRelative("2026-01-15T12:05:00Z", NOW)).toBe("in 5m");
    expect(formatRelative("2026-01-15T11:59:58Z", NOW)).toBe("just now");
  });

  it("truncates in the middle", () => {
    expect(truncateMiddle("0x1234567890abcdef", 6, 4)).toBe("0x1234…cdef");
    expect(truncateMiddle("short")).toBe("short");
  });
});

describe("RelativeTime", () => {
  it("uses the injected clock and exposes the absolute time", async () => {
    render(
      <ClockProvider clock={fixedClock(NOW)}>
        <RelativeTime iso="2026-01-15T10:00:00Z" focusable />
      </ClockProvider>,
    );
    const time = screen.getByText("2h ago");
    expect(time).toHaveAttribute("dateTime", "2026-01-15T10:00:00Z");
    expect(time).toHaveAttribute("title", "2026-01-15 10:00:00 UTC");
    await userEvent.tab();
    expect(screen.getByRole("tooltip")).toHaveTextContent("2026-01-15 10:00:00 UTC");
  });
});

describe("badges", () => {
  it("distinguishes live, simulated and unknown data sources in words", () => {
    render(
      <>
        <DataSourceBadge source="live" />
        <DataSourceBadge source="simulated" />
        <DataSourceBadge source="unknown" />
      </>,
    );
    expect(screen.getByText("Live")).toHaveAttribute("data-source-badge", "live");
    expect(screen.getByText("Simulated")).toHaveAttribute("data-source-badge", "simulated");
    expect(screen.getByText("Source unknown")).toHaveAttribute("data-source-badge", "unknown");
  });

  it("shows an unrecognised data source as unknown, never as live", () => {
    render(<DataSourceBadge source={"onchain" as DataSource} />);
    const badge = screen.getByText("Source unknown");
    expect(badge).toHaveAttribute("data-source-badge", "unknown");
    expect(document.querySelector('[data-source-badge="live"]')).toBeNull();
  });

  it("labels aggregates with their data mode and treats unrecognised modes as unknown", () => {
    render(
      <>
        <DataModeTag mode="simulated" />
        <DataModeTag mode={"realtime" as DataMode} />
      </>,
    );
    expect(screen.getByText("From simulated data")).toHaveAttribute("data-mode-tag", "simulated");
    expect(screen.getByText("Data source unknown")).toHaveAttribute("data-mode-tag", "unknown");
  });

  it("explains provenance on focus", async () => {
    render(<ProvenanceBadge provenance="inferred" rule="source-finality-v1" />);
    await userEvent.tab();
    const trigger = document.activeElement as HTMLElement;
    expect(trigger).toHaveTextContent("Inferred");
    const tip = screen.getByRole("tooltip");
    expect(trigger).toHaveAttribute("aria-describedby", tip.id);
    expect(tip).toHaveTextContent(/Derived by a documented rule/);
    expect(tip).toHaveTextContent("source-finality-v1");
  });

  it("marks the mock API differently from data-source badges", () => {
    const { container } = render(<MockApiMarker />);
    expect(screen.getByText("Mock API")).toHaveAttribute("data-mock-marker");
    expect(container.querySelector("[data-source-badge]")).toBeNull();
  });

  it("pairs a status colour with a glyph and words", () => {
    render(<StatusPill value="circuit_open" />);
    const pill = screen.getByText("Circuit open");
    expect(pill).toHaveClass("pill--crit");
    expect(pill.querySelector(".pill__glyph")).toHaveTextContent("✕");
  });
});

describe("Tabs", () => {
  function Harness() {
    const [value, setValue] = useState("a");
    return (
      <Tabs
        label="Views"
        value={value}
        onChange={setValue}
        items={[
          { id: "a", label: "First", content: <p>First panel</p> },
          { id: "b", label: "Second", content: <p>Second panel</p> },
          { id: "c", label: "Third", content: <p>Third panel</p> },
        ]}
      />
    );
  }

  it("moves between tabs with the arrow keys", async () => {
    const user = userEvent.setup();
    render(<Harness />);
    await user.tab();
    expect(screen.getByRole("tab", { name: "First" })).toHaveFocus();
    await user.keyboard("{ArrowRight}");
    expect(screen.getByRole("tab", { name: "Second" })).toHaveAttribute("aria-selected", "true");
    expect(screen.getByRole("tabpanel")).toHaveTextContent("Second panel");
    await user.keyboard("{End}");
    expect(screen.getByRole("tab", { name: "Third" })).toHaveFocus();
    await user.keyboard("{ArrowRight}");
    expect(screen.getByRole("tab", { name: "First" })).toHaveAttribute("aria-selected", "true");
  });
});

describe("charts", () => {
  it("turns cumulative buckets into per-range counts", () => {
    expect(
      binsFromCumulative([
        { leSeconds: 1800, count: 350 },
        { leSeconds: 600, count: 20 },
        { leSeconds: 3600, count: 400 },
      ]),
    ).toEqual([
      { from: 0, to: 600, count: 20 },
      { from: 600, to: 1800, count: 330 },
      { from: 1800, to: 3600, count: 50 },
    ]);
  });

  it("offers a table view of the histogram", async () => {
    render(
      <Histogram
        label="Latency"
        formatBound={(n) => `${n}s`}
        bins={[
          { from: 0, to: 60, count: 3 },
          { from: 60, to: 120, count: 1 },
        ]}
      />,
    );
    expect(screen.getByRole("img", { name: "0s to 60s: 3 messages" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Show table" }));
    expect(screen.getByRole("cell", { name: "75.0%" })).toBeInTheDocument();
  });

  it("summarises a sparkline for assistive technology", () => {
    render(<Sparkline values={[1, 4, 2]} label="Lag" />);
    expect(screen.getByRole("img")).toHaveAccessibleName("Lag: 3 samples, latest 2, range 1 to 4");
  });
});

describe("ThemeSelect", () => {
  it("overrides the system theme and remembers the choice", async () => {
    render(<ThemeSelect />);
    expect(document.documentElement).not.toHaveAttribute("data-theme");
    await userEvent.selectOptions(screen.getByRole("combobox", { name: "Colour theme" }), "dark");
    expect(document.documentElement).toHaveAttribute("data-theme", "dark");
    expect(window.localStorage.getItem("ccip-sentinel.theme")).toBe("dark");
    await userEvent.selectOptions(screen.getByRole("combobox", { name: "Colour theme" }), "system");
    expect(document.documentElement).not.toHaveAttribute("data-theme");
  });
});
