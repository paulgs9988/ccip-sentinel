import { setupWorker } from "msw/browser";
import { config } from "../config";
import { browserMockHandlers } from "./browserData";

/** Starts the in-browser mock API. Only loaded when VITE_API_MODE=mock in development. */
export async function startMockApi(): Promise<void> {
  const now = Math.floor(Date.now() / 60_000) * 60_000;
  const worker = setupWorker(...browserMockHandlers(now, config.apiBaseUrl));
  await worker.start({ onUnhandledFrame: "bypass", quiet: true });
}
