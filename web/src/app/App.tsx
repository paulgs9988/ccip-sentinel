import { useState } from "react";
import { createBrowserRouter, RouterProvider } from "react-router";
import { AppProviders } from "./providers";
import { routeObjects } from "./routes";

export function App() {
  const [router] = useState(() => createBrowserRouter(routeObjects()));
  return (
    <AppProviders>
      <RouterProvider router={router} />
    </AppProviders>
  );
}
