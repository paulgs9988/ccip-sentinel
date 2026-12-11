import type { ReactNode } from "react";
import type { RouteObject } from "react-router";
import { ChainDetailPage } from "../pages/ChainDetailPage";
import { ChainsPage } from "../pages/ChainsPage";
import { IncidentDetailPage } from "../pages/IncidentDetailPage";
import { IncidentsPage } from "../pages/IncidentsPage";
import { LatencyPage } from "../pages/LatencyPage";
import { MessageDetailPage } from "../pages/MessageDetailPage";
import { MessagesPage } from "../pages/MessagesPage";
import { NotFoundPage } from "../pages/NotFoundPage";
import { OverviewPage } from "../pages/OverviewPage";
import { ProvidersPage } from "../pages/ProvidersPage";
import { ReorgsPage } from "../pages/ReorgsPage";
import { SyncPage } from "../pages/SyncPage";
import { AppShell } from "./AppShell";

export type NavGroup = "Activity" | "Infrastructure";

export interface AppRoute {
  /** Route path relative to the root, React Router syntax. Empty string is the index. */
  path: string;
  title: string;
  element: ReactNode;
  nav?: { group: NavGroup | null; label: string };
  /** "list" views show many entities, "detail" views one. */
  kind: "list" | "detail";
}

/** Every view of the dashboard. Navigation and tests are derived from this list. */
export const appRoutes: AppRoute[] = [
  { path: "", title: "Overview", element: <OverviewPage />, nav: { group: null, label: "Overview" }, kind: "list" },
  { path: "messages", title: "Messages", element: <MessagesPage />, nav: { group: "Activity", label: "Messages" }, kind: "list" },
  { path: "messages/:messageId", title: "Message", element: <MessageDetailPage />, kind: "detail" },
  { path: "latency", title: "Latency", element: <LatencyPage />, nav: { group: "Activity", label: "Latency" }, kind: "list" },
  { path: "incidents", title: "Incidents", element: <IncidentsPage />, nav: { group: "Activity", label: "Incidents" }, kind: "list" },
  { path: "incidents/:incidentId", title: "Incident", element: <IncidentDetailPage />, kind: "detail" },
  { path: "chains", title: "Chains", element: <ChainsPage />, nav: { group: "Infrastructure", label: "Chains" }, kind: "list" },
  { path: "chains/:chainSelector", title: "Chain", element: <ChainDetailPage />, kind: "detail" },
  { path: "providers", title: "Providers", element: <ProvidersPage />, nav: { group: "Infrastructure", label: "Providers" }, kind: "list" },
  { path: "sync", title: "Sync", element: <SyncPage />, nav: { group: "Infrastructure", label: "Sync" }, kind: "list" },
  { path: "reorgs", title: "Reorgs", element: <ReorgsPage />, nav: { group: "Infrastructure", label: "Reorgs" }, kind: "list" },
];

export function routeObjects(): RouteObject[] {
  return [
    {
      path: "/",
      element: <AppShell />,
      children: [
        ...appRoutes.map((r): RouteObject => (r.path === "" ? { index: true, element: r.element } : { path: r.path, element: r.element })),
        { path: "*", element: <NotFoundPage /> },
      ],
    },
  ];
}
