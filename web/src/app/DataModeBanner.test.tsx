import { screen } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";
import type { DataMode, Meta } from "../api/types";
import { problemHandler } from "../mocks/handlers";
import { server } from "../mocks/server";
import { renderWithProviders } from "../test/render";
import { DataModeBanner } from "./DataModeBanner";

function meta(dataMode: DataMode): Meta {
  return {
    name: "ccip-sentinel",
    version: "0.1.0",
    commit: "abc1234",
    builtAt: "2026-01-15T11:00:00Z",
    startedAt: "2026-01-15T11:30:00Z",
    dataMode,
    notice: "Independent project.",
    apiVersion: "v1",
  };
}

const EXPECTED: Record<DataMode, RegExp> = {
  live: /Live data\./,
  simulated: /Simulated data\./,
  mixed: /Mixed live and simulated data\./,
  empty: /No data yet\./,
};

describe("DataModeBanner", () => {
  it.each(Object.keys(EXPECTED) as DataMode[])("states the %s data mode", async (mode) => {
    server.use(http.get("*/api/v1/meta", () => HttpResponse.json(meta(mode), { headers: { "X-Request-Id": "req-1" } })));
    renderWithProviders(<DataModeBanner />);
    const banner = await screen.findByRole("region", { name: "Data source" });
    expect(await screen.findByText(EXPECTED[mode])).toBeInTheDocument();
    expect(banner).toHaveAttribute("data-mode", mode);
  });

  it("treats an unrecognised data mode as unknown, never as live", async () => {
    server.use(http.get("*/api/v1/meta", () => HttpResponse.json({ ...meta("live"), dataMode: "realtime" })));
    renderWithProviders(<DataModeBanner />);
    expect(await screen.findByText(/Data source unknown/)).toBeInTheDocument();
    expect(screen.getByRole("region", { name: "Data source" })).toHaveAttribute("data-mode", "unknown");
  });

  it("warns that the source is unknown when metadata fails, quoting the request id", async () => {
    server.use(
      problemHandler("/api/v1/meta", {
        type: "about:blank",
        title: "Service Unavailable",
        status: 503,
        detail: "Database is starting.",
        requestId: "req-meta-503",
      }),
    );
    renderWithProviders(<DataModeBanner />);
    expect(await screen.findByText(/Data source unknown/)).toBeInTheDocument();
    expect(screen.getByRole("region", { name: "Data source" })).toHaveAttribute("data-mode", "unknown");
    expect(screen.getByText(/req-meta-503/)).toBeInTheDocument();
  });
});
