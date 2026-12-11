import { DEFAULT_SEED, generateFixtures, type Fixtures } from "./fixtures";
import { createHandlers } from "./handlers";

/**
 * Data served by the in-browser mock API. Everything it serves is synthetic, so
 * every entity is labelled simulated; live and mixed variants exist only for tests
 * of the labelling itself.
 */
export function browserMockFixtures(now: number): Fixtures {
  return generateFixtures({ seed: DEFAULT_SEED, now, dataSource: "simulated" });
}

export function browserMockHandlers(now: number, baseUrl: string) {
  return createHandlers(browserMockFixtures(now), { baseUrl, streamIntervalMs: 8_000 });
}
