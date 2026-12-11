import { screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { problemHandler } from "../mocks/handlers";
import { server } from "../mocks/server";
import { renderApp } from "../test/render";
import { api, unwrap } from "./client";
import { ApiError, toApiError } from "./errors";

describe("Problem responses", () => {
  it("become an ApiError with the Problem fields and request id", async () => {
    server.use(
      problemHandler("/api/v1/chains", {
        type: "about:blank",
        title: "Internal Server Error",
        status: 500,
        detail: "An unexpected error occurred.",
        instance: "/api/v1/chains",
        requestId: "req-chains-500",
      }),
    );
    const err = await unwrap(api().GET("/api/v1/chains")).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    const e = err as ApiError;
    expect(e.status).toBe(500);
    expect(e.title).toBe("Internal Server Error");
    expect(e.detail).toBe("An unexpected error occurred.");
    expect(e.requestId).toBe("req-chains-500");
    expect(e.isProblem).toBe(true);
  });

  it("fall back to the X-Request-Id header when the body is not a Problem", () => {
    const res = new Response("bad gateway", { status: 502, headers: { "X-Request-Id": "req-from-header" } });
    const e = toApiError("bad gateway", res);
    expect(e.isProblem).toBe(false);
    expect(e.status).toBe(502);
    expect(e.requestId).toBe("req-from-header");
  });

  it("render in a page with title, detail, status and request id", async () => {
    server.use(
      problemHandler("/api/v1/chains", {
        type: "about:blank",
        title: "Internal Server Error",
        status: 500,
        detail: "Database connection lost.",
        requestId: "req-page-500",
      }),
    );
    renderApp("/chains");
    const alert = await screen.findByRole("alert", undefined, { timeout: 4_000 });
    expect(alert).toHaveTextContent("Internal Server Error");
    expect(alert).toHaveTextContent("HTTP 500");
    expect(alert).toHaveTextContent("Database connection lost.");
    expect(alert.querySelector("[data-request-id]")).toHaveAttribute("data-request-id", "req-page-500");
    expect(alert).toHaveTextContent("req-page-500");
    expect(screen.getByRole("button", { name: "Copy request id" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Try again" })).toBeInTheDocument();
  });

  it("render a not-found detail view with its request id", async () => {
    renderApp(`/incidents/inc-missing`);
    const alert = await screen.findByRole("alert", undefined, { timeout: 4_000 });
    expect(alert).toHaveTextContent("Not Found");
    expect(alert.querySelector("[data-request-id]")?.getAttribute("data-request-id")).toMatch(/^req-mock-/);
  });
});
