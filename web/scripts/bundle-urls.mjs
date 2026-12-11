// URL policy for the production bundle: the dashboard talks only to its own API,
// so dist/ may contain no http(s) URL except the inert strings listed here.

/**
 * Strings that dependencies embed and never fetch. Each entry matches one exact
 * origin and either one exact path or one path prefix.
 */
export const ALLOWED_URLS = [
  // React: base of the decoder link in minified error messages.
  { origin: "https://react.dev", path: "/errors/", match: "prefix" },
  // React Router: documentation hints inside error messages.
  { origin: "https://reactrouter.com", path: "/en/main/routers/picking-a-router", match: "exact" },
  { origin: "https://github.com", path: "/ungap/url-search-params", match: "exact" },
  // React Router: placeholder base for parsing relative URLs.
  { origin: "http://localhost", path: "/", match: "exact" },
  // React DOM: XML namespace identifiers for SVG and MathML elements.
  { origin: "http://www.w3.org", path: "/2000/svg", match: "exact" },
  { origin: "http://www.w3.org", path: "/1999/xlink", match: "exact" },
  { origin: "http://www.w3.org", path: "/1998/Math/MathML", match: "exact" },
  { origin: "http://www.w3.org", path: "/XML/1998/namespace", match: "exact" },
];

const URL_PATTERN = /https?:\/\/[^\s"'`)<>\\]+/g;

export function isAllowedUrl(raw) {
  // Error messages end sentences right after a URL.
  const trimmed = raw.replace(/[.,;:]+$/, "");
  let url;
  try {
    url = new URL(trimmed);
  } catch {
    return false;
  }
  if (url.search || url.hash || url.username || url.password) return false;
  return ALLOWED_URLS.some((entry) =>
    url.origin === entry.origin && (entry.match === "exact" ? url.pathname === entry.path : url.pathname.startsWith(entry.path)),
  );
}

/** Every http(s) URL in `text` that is not on the allow-list. */
export function disallowedUrls(text) {
  return [...text.matchAll(URL_PATTERN)].map((m) => m[0]).filter((u) => !isAllowedUrl(u));
}
