import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { CopyableHash } from "./Hash";
import { ToastProvider } from "./Toast";

const HASH = `0x${"ab".repeat(32)}`;

describe("CopyableHash", () => {
  it("truncates in the middle and keeps the full value available", () => {
    const { container } = render(
      <ToastProvider>
        <CopyableHash value={HASH} label="transaction hash" />
      </ToastProvider>,
    );
    expect(screen.getByText("0xabab…abab")).toBeInTheDocument();
    expect(container.querySelector("code")).toHaveAttribute("title", HASH);
    expect(screen.getByText(HASH)).toHaveClass("visually-hidden");
  });

  it("copies the full value and confirms it", async () => {
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    render(
      <ToastProvider>
        <CopyableHash value={HASH} label="transaction hash" />
      </ToastProvider>,
    );
    await user.click(screen.getByRole("button", { name: "Copy transaction hash" }));
    expect(writeText).toHaveBeenCalledWith(HASH);
    expect(await screen.findByText("Copied transaction hash")).toBeInTheDocument();
  });

  it("reports a failed copy", async () => {
    const user = userEvent.setup();
    Object.defineProperty(navigator, "clipboard", { value: { writeText: vi.fn().mockRejectedValue(new Error("denied")) }, configurable: true });
    Object.defineProperty(document, "execCommand", { value: () => false, configurable: true });
    render(
      <ToastProvider>
        <CopyableHash value={HASH} label="address" />
      </ToastProvider>,
    );
    await user.click(screen.getByRole("button", { name: "Copy address" }));
    expect(await screen.findByText("Could not copy address")).toBeInTheDocument();
  });

  it("shows short values whole", () => {
    render(
      <ToastProvider>
        <CopyableHash value="req-1" label="request id" />
      </ToastProvider>,
    );
    expect(screen.getByText("req-1")).toBeInTheDocument();
  });
});
