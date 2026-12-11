import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./app/App";
import "./ui/tokens.css";
import "./ui/base.css";
import "./ui/components.css";
import { applyTheme } from "./ui/theme";

async function start() {
  try {
    const stored = window.localStorage.getItem("ccip-sentinel.theme");
    if (stored === "light" || stored === "dark") applyTheme(stored);
  } catch {
    // ignore unavailable storage
  }
  if (import.meta.env.DEV && import.meta.env.VITE_API_MODE === "mock") {
    const { startMockApi } = await import("./mocks/browser");
    await startMockApi();
  }
  const root = document.getElementById("root");
  if (!root) throw new Error("Missing #root element");
  createRoot(root).render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
}

void start();
