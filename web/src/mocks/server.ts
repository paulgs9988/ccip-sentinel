import { setupServer } from "msw/node";
import { config } from "../config";
import { DEFAULT_NOW, DEFAULT_SEED, generateFixtures, type FixtureOptions } from "./fixtures";
import { createHandlers } from "./handlers";

/** Fixture clock used by every test: 2026-01-15T12:00:00Z. */
export const TEST_NOW = DEFAULT_NOW;

export function testFixtures(options: FixtureOptions = {}) {
  return generateFixtures({ seed: DEFAULT_SEED, now: TEST_NOW, ...options });
}

export function testHandlers(options: FixtureOptions = {}) {
  return createHandlers(testFixtures(options), { baseUrl: config.apiBaseUrl });
}

export const server = setupServer(...testHandlers());
