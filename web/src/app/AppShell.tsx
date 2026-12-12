import { Link, Outlet, useLocation } from "react-router";
import { config } from "../config";
import { MockApiMarker } from "../ui/Badge";
import { ErrorBoundary } from "../ui/States";
import { ThemeSelect } from "../ui/theme";
import { DataModeBanner } from "./DataModeBanner";
import { appRoutes, type NavGroup } from "./routes";
import { StreamIndicator } from "./StreamIndicator";

const GROUPS: (NavGroup | null)[] = [null, "Activity", "Infrastructure"];

function Nav() {
  const { pathname } = useLocation();
  const current = appRoutes
    .filter((route) => route.nav && (route.path === "" ? pathname === "/" : pathname === `/${route.path}` || pathname.startsWith(`/${route.path}/`)))
    .sort((a, b) => b.path.length - a.path.length)[0]?.path;
  return (
    <nav className="nav" aria-label="Main">
      {GROUPS.map((group) => {
        const items = appRoutes.filter((r) => r.nav && r.nav.group === group);
        return (
          <div className="nav__group" key={group ?? "top"}>
            {group ? <p className="nav__heading">{group}</p> : null}
            <ul className="nav__list">
              {items.map((r) => (
                <li key={r.path}>
                  <Link to={`/${r.path}`} aria-current={r.path === current ? "page" : undefined} className={`nav__link${r.path === current ? " active" : ""}`}>
                    {r.nav?.label}
                  </Link>
                </li>
              ))}
            </ul>
          </div>
        );
      })}
    </nav>
  );
}

export function Footer() {
  return (
    <footer className="footer">
      <p>
        CCIP Sentinel is an independent open-source project. It is not affiliated with, sponsored by or endorsed by Chainlink
        Labs. It reads public on-chain data only.
      </p>
    </footer>
  );
}

export function AppShell() {
  const location = useLocation();
  return (
    <div className={`shell${config.apiMode === "mock" ? " shell--mock" : ""}`}>
      <a href="#main" className="skip-link">
        Skip to content
      </a>
      <aside className="shell__side">
        <div className="brand">
          <span className="brand__mark" aria-hidden="true" />
          <span className="brand__name">CCIP Sentinel</span>
        </div>
        <Nav />
      </aside>
      <div className="shell__body">
        <header className="topbar">
          <div className="topbar__left">{config.apiMode === "mock" ? <MockApiMarker /> : null}</div>
          <div className="topbar__right">
            <StreamIndicator />
            <ThemeSelect />
          </div>
        </header>
        <DataModeBanner />
        <main id="main" className="main" tabIndex={-1}>
          <ErrorBoundary resetKey={location.pathname}>
            <Outlet />
          </ErrorBoundary>
        </main>
        <Footer />
      </div>
    </div>
  );
}
