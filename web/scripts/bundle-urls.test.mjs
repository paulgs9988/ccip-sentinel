import { describe, expect, it } from "vitest";
import { ALLOWED_URLS, disallowedUrls, isAllowedUrl } from "./bundle-urls.mjs";

describe("bundle URL allow-list", () => {
  it("passes each allow-listed string exactly as shipped", () => {
    expect(isAllowedUrl("https://react.dev/errors/")).toBe(true);
    expect(isAllowedUrl("https://reactrouter.com/en/main/routers/picking-a-router.")).toBe(true);
    expect(isAllowedUrl("https://github.com/ungap/url-search-params.")).toBe(true);
    expect(isAllowedUrl("http://localhost")).toBe(true);
    expect(isAllowedUrl("http://www.w3.org/2000/svg")).toBe(true);
    expect(isAllowedUrl("http://www.w3.org/1999/xlink")).toBe(true);
    expect(isAllowedUrl("http://www.w3.org/1998/Math/MathML")).toBe(true);
    expect(isAllowedUrl("http://www.w3.org/XML/1998/namespace")).toBe(true);
  });

  it("fails any other origin", () => {
    expect(isAllowedUrl("https://example.com/errors/")).toBe(false);
    expect(isAllowedUrl("https://react.dev.evil.test/errors/")).toBe(false);
    expect(isAllowedUrl("http://react.dev/errors/")).toBe(false);
    expect(isAllowedUrl("https://cdn.example.net/app.js")).toBe(false);
  });

  it("rejects a longer path, a different path and a query on every entry", () => {
    const rejected = [
      "https://react.dev/errors/collect",
      "https://react.dev/errors/123/extra",
      "https://react.dev/errors/418",
      "https://react.dev/learn",
      "https://react.dev/errors/?args[]=1",
      "https://reactrouter.com/en/main/routers/picking-a-router/collect",
      "https://reactrouter.com/en/main/other",
      "https://github.com/ungap/url-search-params/issues",
      "https://github.com/someone/else",
      "http://localhost/api",
      "http://localhost/?q=1",
      "http://www.w3.org/2000/svg/extra",
      "http://www.w3.org/1999/xlink/extra",
      "http://www.w3.org/1998/Math/MathML/extra",
      "http://www.w3.org/XML/1998/namespace/extra",
    ];
    for (const url of rejected) expect(isAllowedUrl(url), url).toBe(false);
    // Every entry has at least one rejected extension above.
    for (const entry of ALLOWED_URLS) {
      expect(rejected.some((u) => u.startsWith(entry.origin + entry.path.replace(/\/$/, ""))), `${entry.origin}${entry.path}`).toBe(true);
    }
  });

  it("lists only the disallowed URLs in a text", () => {
    const text = 'a="https://react.dev/errors/"+e; fetch("https://api.example.com/x"); ns="http://www.w3.org/2000/svg"';
    expect(disallowedUrls(text)).toEqual(["https://api.example.com/x"]);
  });
});
