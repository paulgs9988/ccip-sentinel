import { render } from "@testing-library/react";
import { createMemoryRouter, RouterProvider } from "react-router";
import { AppProviders, createQueryClient } from "../app/providers";
import { routeObjects } from "../app/routes";
import { TEST_NOW } from "../mocks/server";
import { fixedClock } from "../ui/clock";
import type { ReactElement } from "react";

/** Renders the whole dashboard at `path` with a fixed clock and no live stream. */
export function renderApp(path: string) {
  const router = createMemoryRouter(routeObjects(), { initialEntries: [path] });
  const queryClient = createQueryClient({ retry: false });
  const utils = render(
    <AppProviders queryClient={queryClient} clock={fixedClock(TEST_NOW)} createEventSource={null} liveUpdates={false}>
      <RouterProvider router={router} />
    </AppProviders>,
  );
  return { ...utils, router, queryClient };
}

/** Renders a component inside the app providers (no router). */
export function renderWithProviders(ui: ReactElement) {
  const queryClient = createQueryClient({ retry: false });
  return {
    ...render(
      <AppProviders queryClient={queryClient} clock={fixedClock(TEST_NOW)} createEventSource={null} liveUpdates={false}>
        {ui}
      </AppProviders>,
    ),
    queryClient,
  };
}
