import { setupWorker } from "msw/browser";
import { config } from "../config";
import { DEFAULT_SEED, generateFixtures } from "./fixtures";
import { createHandlers } from "./handlers";

/** Starts the in-browser mock API. Only loaded when VITE_API_MODE=mock in development. */
export async function startMockApi(): Promise<void> {
  const now = Math.floor(Date.now() / 60_000) * 60_000;
  const db = generateFixtures({ seed: DEFAULT_SEED, now });
  const worker = setupWorker(...createHandlers(db, { baseUrl: config.apiBaseUrl, streamIntervalMs: 8_000 }));
  await worker.start({ onUnhandledFrame: "bypass", quiet: true });
}
